namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.Extensibility;
using NServiceBus.Features;
using NServiceBus.Unicast.Messages;
using NUnit.Framework;

/// <summary>
/// Runs the delayed retry feature in a real endpoint. These tests fail if NServiceBus stops providing the
/// side effects of <see cref="DelayedRetry.GetRoutingContexts"/> that <see cref="AckDeadlineDelayedRetry"/> relies on.
/// </summary>
[TestFixture]
[NonParallelizable]
public class CoreDelayedRetryContractTests
{
    FakeTransport transport = null!;
    ServiceProvider serviceProvider = null!;
    IHostedService[] hostedServices = [];
    MeterListener meterListener = null!;
    readonly ConcurrentQueue<int> retryAttempts = new();
    long delayedRetryMeasurements;

    [SetUp]
    public async Task StartEndpoint()
    {
        retryAttempts.Clear();
        delayedRetryMeasurements = 0;
        DelayedSendHandler.Exceptions.Clear();

        meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument is { Meter.Name: "NServiceBus.Core.Pipeline.Incoming", Name: "nservicebus.recoverability.delayed" })
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref delayedRetryMeasurements, value));
        meterListener.Start();

        transport = new FakeTransport();

        var configuration = new EndpointConfiguration("DelayedRetryContract");
        configuration.UseTransport(transport);
        configuration.UseSerialization<SystemJsonSerializer>();
        configuration.AssemblyScanner().Disable = true;
        configuration.AddHandler<FailingHandler>();
        configuration.AddHandler<DelayedSendHandler>();
        configuration.EnableFeature<TestSatelliteFeature>();
        configuration.SendFailedMessagesTo("error");

        var recoverability = configuration.Recoverability();
        recoverability.Immediate(settings => settings.NumberOfRetries(0));
        recoverability.Delayed(settings =>
        {
            settings.NumberOfRetries(2);
            settings.TimeIncrease(TimeSpan.FromSeconds(5));
            settings.OnMessageBeingRetried((message, _) =>
            {
                retryAttempts.Enqueue(message.RetryAttempt);
                return Task.CompletedTask;
            });
        });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNServiceBusEndpoint(configuration);
        serviceProvider = services.BuildServiceProvider();
        hostedServices = [.. serviceProvider.GetServices<IHostedService>()];

        // Runs the lifecycle in the order the generic host does.
        foreach (var hostedService in hostedServices.OfType<IHostedLifecycleService>())
        {
            await hostedService.StartingAsync(CancellationToken.None).ConfigureAwait(false);
        }

        foreach (var hostedService in hostedServices)
        {
            await hostedService.StartAsync(CancellationToken.None).ConfigureAwait(false);
        }

        foreach (var hostedService in hostedServices.OfType<IHostedLifecycleService>())
        {
            await hostedService.StartedAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    [TearDown]
    public async Task StopEndpoint()
    {
        foreach (var hostedService in hostedServices.Reverse().OfType<IHostedLifecycleService>())
        {
            await hostedService.StoppingAsync(CancellationToken.None).ConfigureAwait(false);
        }

        foreach (var hostedService in hostedServices.Reverse())
        {
            await hostedService.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }

        foreach (var hostedService in hostedServices.Reverse().OfType<IHostedLifecycleService>())
        {
            await hostedService.StoppedAsync(CancellationToken.None).ConfigureAwait(false);
        }

        await serviceProvider.DisposeAsync().ConfigureAwait(false);
        meterListener.Dispose();
    }

    [Test]
    public async Task DelayedRetries_RedeliverTheReceivedMessageWithoutDispatching()
    {
        var message = Message<FailingMessage>();

        var first = await transport.Receiver.Deliver(message).ConfigureAwait(false);
        var firstDispatches = transport.DispatchedOperations.Count;
        var second = await transport.Receiver.Deliver(message).ConfigureAwait(false);
        var secondDispatches = transport.DispatchedOperations.Count;
        var third = await transport.Receiver.Deliver(message).ConfigureAwait(false);

        meterListener.RecordObservableInstruments();

        Assert.Multiple(() =>
        {
            Assert.That(first, Is.EqualTo(ProcessingOutcome.RedeliverAfter(5)));
            Assert.That(second, Is.EqualTo(ProcessingOutcome.RedeliverAfter(10)));
            Assert.That(firstDispatches + secondDispatches, Is.Zero, "Delayed retries must not dispatch a copy");
            Assert.That(retryAttempts, Is.EqualTo(new[] { 1, 2 }), "OnMessageBeingRetried must be raised for each delayed retry");
            Assert.That(Interlocked.Read(ref delayedRetryMeasurements), Is.EqualTo(2), "The delayed retry metric must be recorded");

            // The injected retry count makes the default policy stop after the configured two delayed retries.
            Assert.That(third, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(transport.DispatchedOperations.Single().Destination, Is.EqualTo("error"));
            Assert.That(transport.DispatchedOperations.Single().Message.Headers, Does.ContainKey(Headers.DelayedRetriesTimestamp));
        });
    }

    [Test]
    public async Task DelayedSend_ThrowsWhereTheMessageIsSent()
    {
        var outcome = await transport.Receiver.Deliver(Message<DelayedSendMessage>()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(DelayedSendHandler.Exceptions, Has.Count.EqualTo(2).And.All.TypeOf<NotSupportedException>());
            Assert.That(transport.DispatchedOperations, Is.Empty);
        });
    }

    [Test]
    public async Task SatelliteDelayedRetries_RedeliverWithoutPublishingACopy()
    {
        var message = Message<FailingMessage>();
        var satellite = transport.SatelliteReceiver;

        var first = await satellite.Deliver(message).ConfigureAwait(false);
        var firstDispatches = transport.DispatchedOperations.Count;
        var second = await satellite.Deliver(message).ConfigureAwait(false);
        var secondDispatches = transport.DispatchedOperations.Count;
        var third = await satellite.Deliver(message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(first, Is.EqualTo(ProcessingOutcome.RedeliverAfter(5)));
            Assert.That(second, Is.EqualTo(ProcessingOutcome.RedeliverAfter(10)));
            Assert.That(firstDispatches + secondDispatches, Is.Zero);
            Assert.That(third, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(transport.DispatchedOperations.Single().Destination, Is.EqualTo("error"));
            Assert.That(transport.DispatchedOperations.Single().Message.Headers, Does.ContainKey(Headers.DelayedRetriesTimestamp));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task InsufficientRetention_MovesToErrorWithoutDelaying(bool satellite)
    {
        var message = Message<FailingMessage>();
        message.PublishTime = Timestamp.FromDateTimeOffset(DateTimeOffset.UtcNow.AddDays(-7).AddSeconds(20));
        var receiver = satellite ? transport.SatelliteReceiver : transport.Receiver;

        var outcome = await receiver.Deliver(message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(transport.DispatchedOperations.Single().Destination, Is.EqualTo("error"));
            Assert.That(transport.DispatchedOperations.Single().Message.Headers[Faults.FaultsHeaderKeys.Message], Does.Contain("remaining Pub/Sub retention"));
            Assert.That(transport.DispatchedOperations.Single().Properties.DelayDeliveryWith, Is.Null);
            Assert.That(retryAttempts, Is.Empty);
            Assert.That(Interlocked.Read(ref delayedRetryMeasurements), Is.Zero);
        });
    }

    sealed class TestSatelliteFeature : Feature
    {
        protected override void Setup(FeatureConfigurationContext context) =>
            context.AddSatelliteReceiver("retry-satellite", new QueueAddress("satellite-input"), PushRuntimeSettings.Default,
                (config, error) => DefaultRecoverabilityPolicy.Invoke(config, error),
                (_, _, _) => throw new InvalidOperationException("Simulated satellite failure"));
    }

    static PubsubMessage Message<T>() => new()
    {
        MessageId = Guid.NewGuid().ToString(),
        PublishTime = Timestamp.FromDateTimeOffset(DateTimeOffset.UtcNow),
        Data = ByteString.CopyFromUtf8("{}"),
        Attributes =
        {
            [Headers.MessageId] = Guid.NewGuid().ToString(),
            [Headers.EnclosedMessageTypes] = typeof(T).FullName!,
            [Headers.ContentType] = "application/json"
        }
    };

    public class FailingMessage : ICommand;

    public class DelayedSendMessage : ICommand;

    public class DelayedCommand : ICommand;

    public class FailingHandler : IHandleMessages<FailingMessage>
    {
        public Task Handle(FailingMessage message, IMessageHandlerContext context) => throw new InvalidOperationException("Simulated failure");
    }

    public class DelayedSendHandler : IHandleMessages<DelayedSendMessage>
    {
        public static readonly ConcurrentQueue<Exception> Exceptions = new();

        public async Task Handle(DelayedSendMessage message, IMessageHandlerContext context)
        {
            var delayed = new SendOptions();
            delayed.RouteToThisEndpoint();
            delayed.DelayDeliveryWith(TimeSpan.FromMinutes(1));

            var scheduled = new SendOptions();
            scheduled.RouteToThisEndpoint();
            scheduled.DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1));

            foreach (var options in new[] { delayed, scheduled })
            {
                try
                {
                    await context.Send(new DelayedCommand(), options).ConfigureAwait(false);
                }
                catch (NotSupportedException ex)
                {
                    Exceptions.Enqueue(ex);
                }
            }
        }
    }

    sealed class FakeTransport : TransportDefinition
    {
        public FakeTransport() : base(TransportTransactionMode.ReceiveOnly, supportsDelayedDelivery: true, supportsPublishSubscribe: true, supportsTTBR: false) =>
            EnableEndpointFeature<AckDeadlineDelayedRetryFeature>();

        public FakeReceiver Receiver { get; private set; } = null!;

        public FakeReceiver SatelliteReceiver { get; private set; } = null!;

        public ConcurrentQueue<UnicastTransportOperation> DispatchedOperations { get; } = new();

        public override Task<TransportInfrastructure> Initialize(HostSettings hostSettings, ReceiveSettings[] receivers, string[] sendingAddresses, CancellationToken cancellationToken = default)
        {
            var fakeReceivers = receivers.Select(r => new FakeReceiver(r.Id, r.ReceiveAddress.BaseAddress, hostSettings.CriticalErrorAction)).ToArray();
            Receiver = fakeReceivers.Single(r => r.ReceiveAddress == "DelayedRetryContract");
            SatelliteReceiver = fakeReceivers.Single(r => r.ReceiveAddress == "satellite-input");
            return Task.FromResult<TransportInfrastructure>(new FakeInfrastructure(fakeReceivers, DispatchedOperations));
        }

        public override IReadOnlyCollection<TransportTransactionMode> GetSupportedTransactionModes() => [TransportTransactionMode.ReceiveOnly];
    }

    sealed class FakeInfrastructure : TransportInfrastructure
    {
        public FakeInfrastructure(FakeReceiver[] receivers, ConcurrentQueue<UnicastTransportOperation> dispatchedOperations)
        {
            Dispatcher = new FakeDispatcher(dispatchedOperations);
            Receivers = receivers.ToDictionary(r => r.Id, r => (IMessageReceiver)r);
            foreach (var receiver in receivers)
            {
                var policy = new SubscriptionRetentionPolicy("error", Dispatcher, NullLogger.Instance, TimeProvider.System);
                policy.Configure("subscription", new Subscription { MessageRetentionDuration = Duration.FromTimeSpan(TimeSpan.FromDays(7)) });
                receiver.RetentionPolicy = policy;
            }
        }

        public override Task Shutdown(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public override string ToTransportAddress(QueueAddress address) => address.BaseAddress;
    }

    sealed class FakeDispatcher : IMessageDispatcher
    {
        readonly GooglePubSubMessageDispatcher dispatcher;
        readonly ConcurrentQueue<UnicastTransportOperation> dispatchedOperations;

        public FakeDispatcher(ConcurrentQueue<UnicastTransportOperation> dispatchedOperations)
        {
            this.dispatchedOperations = dispatchedOperations;
            var settings = new GooglePubSubTransportSettings(new GooglePubSubTransportOptions(), "project");
            dispatcher = new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), new PubSubClientFactory(settings, null), NullLogger<GooglePubSubMessageDispatcher>.Instance);
        }

        public async Task Dispatch(TransportOperations outgoingMessages, TransportTransaction transaction, CancellationToken cancellationToken = default)
        {
            if (outgoingMessages.UnicastTransportOperations.Any(o => o.Properties.DelayDeliveryWith is not null))
            {
                // The real dispatcher must capture satellite retries before creating a Pub/Sub client.
                await dispatcher.Dispatch(outgoingMessages, transaction, cancellationToken).ConfigureAwait(false);
                return;
            }

            foreach (var operation in outgoingMessages.UnicastTransportOperations)
            {
                dispatchedOperations.Enqueue(operation);
            }
        }
    }

    // Runs the transport's MessageProcessor, as the subscription pump does, without Pub/Sub.
    sealed class FakeReceiver(string id, string receiveAddress, Action<string, Exception, CancellationToken> criticalErrorAction) : IMessageReceiver
    {
        MessageProcessor? processor;

        public SubscriptionRetentionPolicy? RetentionPolicy { get; set; }

        public string Id { get; } = id;

        public string ReceiveAddress { get; } = receiveAddress;

        public ISubscriptionManager? Subscriptions { get; } = new NoSubscriptions();

        public Task<ProcessingOutcome> Deliver(PubsubMessage message, CancellationToken cancellationToken = default) => processor!.Process("subscription", message, cancellationToken);

        public Task Initialize(PushRuntimeSettings limitations, OnMessage onMessage, OnError onError, CancellationToken cancellationToken = default)
        {
            processor = new MessageProcessor(ReceiveAddress, onMessage, onError, criticalErrorAction, new RetryStateTracker(), RetentionPolicy);
            return Task.CompletedTask;
        }

        public Task StartReceive(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task ChangeConcurrency(PushRuntimeSettings limitations, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task StopReceive(CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    sealed class NoSubscriptions : ISubscriptionManager
    {
        public Task SubscribeAll(MessageMetadata[] eventTypes, ContextBag context, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task Unsubscribe(MessageMetadata eventType, ContextBag context, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }
}