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
using Microsoft.Extensions.Logging;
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
    CapturingLogger logger = null!;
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
        RequestedDelay = null;
        RequestImmediateRetry = false;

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

        logger = new CapturingLogger();
        transport = new FakeTransport(logger);
        serviceProvider = BuildEndpoint(CreateConfiguration(transport, numberOfDelayedRetries: 2, TimeSpan.FromSeconds(5)), logger);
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

    EndpointConfiguration CreateConfiguration(FakeTransport fakeTransport, int numberOfDelayedRetries, TimeSpan timeIncrease, int numberOfImmediateRetries = 0)
    {
        var configuration = new EndpointConfiguration("DelayedRetryContract");
        configuration.UseTransport(fakeTransport);
        configuration.UseSerialization<SystemJsonSerializer>();
        configuration.AssemblyScanner().Disable = true;
        configuration.AddHandler<FailingHandler>();
        configuration.AddHandler<DelayedSendHandler>();
        configuration.EnableFeature<TestSatelliteFeature>();
        configuration.SendFailedMessagesTo("error");

        var recoverability = configuration.Recoverability();
        recoverability.Immediate(settings => settings.NumberOfRetries(numberOfImmediateRetries));
        recoverability.Delayed(settings =>
        {
            settings.NumberOfRetries(numberOfDelayedRetries);
            settings.TimeIncrease(timeIncrease);
            settings.OnMessageBeingRetried((message, _) =>
            {
                retryAttempts.Enqueue(message.RetryAttempt);
                return Task.CompletedTask;
            });
        });
        recoverability.CustomPolicy(Policy);

        return configuration;
    }

    static ServiceProvider BuildEndpoint(EndpointConfiguration configuration, CapturingLogger logger)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.AddProvider(logger));
        services.AddNServiceBusEndpoint(configuration);
        return services.BuildServiceProvider();
    }

    // Lets a test request a retry that the configured default policy cannot produce.
    static TimeSpan? RequestedDelay;
    static bool RequestImmediateRetry;

    static RecoverabilityAction Policy(RecoverabilityConfig config, ErrorContext errorContext) =>
        RequestImmediateRetry ? RecoverabilityAction.ImmediateRetry()
        : RequestedDelay is { } delay ? RecoverabilityAction.DelayedRetry(delay)
        : DefaultRecoverabilityPolicy.Invoke(config, errorContext);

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
        logger.Dispose();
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
            Assert.That(transport.DispatchedOperations.Single().Message.Headers[Faults.FaultsHeaderKeys.Message], Is.EqualTo(HandlerExceptionMessage(satellite)));
            Assert.That(transport.DispatchedOperations.Single().Properties.DelayDeliveryWith, Is.Null);
            Assert.That(logger.Warnings, Has.Exactly(1).Contains("remaining Pub/Sub retention"));
            Assert.That(retryAttempts, Is.Empty);
            Assert.That(Interlocked.Read(ref delayedRetryMeasurements), Is.Zero);
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DelayOverMax_MovesToErrorWithTheHandlerException(bool satellite)
    {
        RequestedDelay = TimeSpan.FromSeconds(601);
        var receiver = satellite ? transport.SatelliteReceiver : transport.Receiver;

        var outcome = await receiver.Deliver(Message<FailingMessage>()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            var sent = transport.DispatchedOperations.Single();
            Assert.That(sent.Destination, Is.EqualTo("error"));
            Assert.That(sent.Message.Headers[Faults.FaultsHeaderKeys.ExceptionType], Is.EqualTo(typeof(InvalidOperationException).FullName));
            Assert.That(sent.Message.Headers[Faults.FaultsHeaderKeys.Message], Is.EqualTo(HandlerExceptionMessage(satellite)));
            Assert.That(sent.Properties.DelayDeliveryWith, Is.Null);
            Assert.That(logger.Warnings, Has.Exactly(1).Contains("600 seconds"));
            Assert.That(retryAttempts, Is.Empty);
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task LastDelivery_MovesImmediateRetryToErrorWithFaultHeaders(bool satellite)
    {
        RequestImmediateRetry = true;
        var receiver = satellite ? transport.SatelliteReceiver : transport.Receiver;

        var beforeLast = await receiver.Deliver(Message<FailingMessage>(), deliveryAttempt: DeadLetterMaxDeliveryAttempts - 1).ConfigureAwait(false);
        var last = await receiver.Deliver(Message<FailingMessage>(), deliveryAttempt: DeadLetterMaxDeliveryAttempts).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(beforeLast, Is.EqualTo(ProcessingOutcome.Nack));
            Assert.That(last, Is.EqualTo(ProcessingOutcome.Ack));
            var sent = transport.DispatchedOperations.Single();
            Assert.That(sent.Destination, Is.EqualTo("error"));
            Assert.That(sent.Message.Headers[Faults.FaultsHeaderKeys.ExceptionType], Is.EqualTo(typeof(InvalidOperationException).FullName));
            Assert.That(sent.Message.Headers[Faults.FaultsHeaderKeys.Message], Is.EqualTo(HandlerExceptionMessage(satellite)));
            Assert.That(sent.Message.Headers[Faults.FaultsHeaderKeys.FailedQ], Is.EqualTo(receiver.ReceiveAddress));
            if (!satellite)
            {
                // Core's move to the error queue adds these, so they show the pipeline path used it.
                Assert.That(sent.Message.Headers[Headers.ProcessingEndpoint], Is.EqualTo("DelayedRetryContract"));
            }

            Assert.That(logger.Warnings, Has.Exactly(1).Contains("immediate retry").And.Contains("MaxDeliveryAttempts of 5,"));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task LastDelivery_MovesDelayedRetryToErrorWithoutRetrying(bool satellite)
    {
        var receiver = satellite ? transport.SatelliteReceiver : transport.Receiver;

        var outcome = await receiver.Deliver(Message<FailingMessage>(), deliveryAttempt: DeadLetterMaxDeliveryAttempts + 1).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            var sent = transport.DispatchedOperations.Single();
            Assert.That(sent.Destination, Is.EqualTo("error"));
            Assert.That(sent.Message.Headers[Faults.FaultsHeaderKeys.Message], Is.EqualTo(HandlerExceptionMessage(satellite)));
            Assert.That(sent.Properties.DelayDeliveryWith, Is.Null);
            Assert.That(retryAttempts, Is.Empty);
            Assert.That(logger.Warnings, Has.Exactly(1).Contains("delayed retry of 00:00:05"));
            Assert.That(logger.Warnings, Has.Exactly(1).Contains("did not forward the message to the dead-letter topic"));
        });
    }

    [Test]
    public async Task DefaultPolicyBelowMaxDeliveryAttempts_WarnsAtStartup()
    {
        using var startupLogger = new CapturingLogger();
        var configuration = CreateConfiguration(new FakeTransport(startupLogger), numberOfDelayedRetries: 1, TimeSpan.FromSeconds(5), numberOfImmediateRetries: 2);

        await StartAndStop(configuration, startupLogger, CancellationToken.None).ConfigureAwait(false);

        // Also fails if core renames the immediate retries setting key the transport reads.
        Assert.That(startupLogger.Warnings, Has.Exactly(2).Contains("2 immediate retries and 1 delayed retries needs 6 delivery attempts"), "One warning for each receiver");
    }

    [Test]
    public async Task DelayedRetriesConfigurationOverMax_FailsAtStartup()
    {
        using var startupLogger = new CapturingLogger();
        var configuration = CreateConfiguration(new FakeTransport(startupLogger), numberOfDelayedRetries: 3, TimeSpan.FromSeconds(201));

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => StartAndStop(configuration, startupLogger, CancellationToken.None)).ConfigureAwait(false);

        // Also fails if core renames the setting keys the transport reads.
        Assert.That(exception!.Message, Does.Contain("3 retries").And.Contain("00:03:21"));
    }

    [Test]
    public async Task SendOnlyEndpoint_IgnoresDelayedRetriesConfiguration()
    {
        using var startupLogger = new CapturingLogger();
        var configuration = new EndpointConfiguration("DelayedRetryContractSendOnly");
        configuration.UseTransport(new FakeTransport(startupLogger));
        configuration.UseSerialization<SystemJsonSerializer>();
        configuration.AssemblyScanner().Disable = true;
        configuration.SendOnly();
        configuration.Recoverability().Delayed(settings => settings.NumberOfRetries(3).TimeIncrease(TimeSpan.FromSeconds(201)));

        await StartAndStop(configuration, startupLogger, CancellationToken.None).ConfigureAwait(false);
    }

    static async Task StartAndStop(EndpointConfiguration configuration, CapturingLogger startupLogger, CancellationToken cancellationToken)
    {
        var provider = BuildEndpoint(configuration, startupLogger);
        try
        {
            var services = provider.GetServices<IHostedService>().ToArray();
            foreach (var hostedService in services.OfType<IHostedLifecycleService>())
            {
                await hostedService.StartingAsync(cancellationToken).ConfigureAwait(false);
            }

            foreach (var hostedService in services)
            {
                await hostedService.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            foreach (var hostedService in services.Reverse())
            {
                await hostedService.StopAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            await provider.DisposeAsync().ConfigureAwait(false);
        }
    }

    static string HandlerExceptionMessage(bool satellite) => satellite ? "Simulated satellite failure" : "Simulated failure";

    sealed class TestSatelliteFeature : Feature
    {
        protected override void Setup(FeatureConfigurationContext context) =>
            context.AddSatelliteReceiver("retry-satellite", new QueueAddress("satellite-input"), PushRuntimeSettings.Default,
                Policy,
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

    // The dead-letter policy FakeInfrastructure configures on each receiver's subscription.
    const int DeadLetterMaxDeliveryAttempts = 5;

    sealed class FakeTransport : TransportDefinition
    {
        readonly CapturingLogger logger;

        public FakeTransport(CapturingLogger logger) : base(TransportTransactionMode.ReceiveOnly, supportsDelayedDelivery: true, supportsPublishSubscribe: true, supportsTTBR: false)
        {
            this.logger = logger;
            EnableEndpointFeature<AckDeadlineDelayedRetryFeature>();
        }

        public FakeReceiver Receiver { get; private set; } = null!;

        public FakeReceiver SatelliteReceiver { get; private set; } = null!;

        public ConcurrentQueue<UnicastTransportOperation> DispatchedOperations { get; } = new();

        public override Task<TransportInfrastructure> Initialize(HostSettings hostSettings, ReceiveSettings[] receivers, string[] sendingAddresses, CancellationToken cancellationToken = default)
        {
            var fakeReceivers = receivers.Select(r => new FakeReceiver(r.Id, r.ReceiveAddress.BaseAddress, hostSettings.CriticalErrorAction)).ToArray();
            // A send-only endpoint has no receivers.
            Receiver = fakeReceivers.SingleOrDefault(r => r.ReceiveAddress == "DelayedRetryContract")!;
            SatelliteReceiver = fakeReceivers.SingleOrDefault(r => r.ReceiveAddress == "satellite-input")!;
            var defaultPolicyRetries = DefaultPolicyRetries.FromSettings(hostSettings.CoreSettings!);
            return Task.FromResult<TransportInfrastructure>(new FakeInfrastructure(fakeReceivers, DispatchedOperations, logger, defaultPolicyRetries));
        }

        public override IReadOnlyCollection<TransportTransactionMode> GetSupportedTransactionModes() => [TransportTransactionMode.ReceiveOnly];
    }

    sealed class FakeInfrastructure : TransportInfrastructure
    {
        public FakeInfrastructure(FakeReceiver[] receivers, ConcurrentQueue<UnicastTransportOperation> dispatchedOperations, CapturingLogger logger, DefaultPolicyRetries defaultPolicyRetries)
        {
            Dispatcher = new FakeDispatcher(dispatchedOperations);
            Receivers = receivers.ToDictionary(r => r.Id, r => (IMessageReceiver)r);
            foreach (var receiver in receivers)
            {
                var errorQueue = new ManualErrorQueueMove("error", Dispatcher, TimeProvider.System);
                receiver.ErrorQueue = errorQueue;
                var subscription = new Subscription
                {
                    MessageRetentionDuration = Duration.FromTimeSpan(TimeSpan.FromDays(7)),
                    DeadLetterPolicy = new DeadLetterPolicy { DeadLetterTopic = "projects/project/topics/dead-letter", MaxDeliveryAttempts = DeadLetterMaxDeliveryAttempts }
                };
                var retentionPolicy = new SubscriptionRetentionPolicy(errorQueue, logger, TimeProvider.System);
                retentionPolicy.Configure("subscription", subscription);
                receiver.RetentionPolicy = retentionPolicy;
                var deadLetterPolicy = new SubscriptionDeadLetterPolicy(errorQueue, logger, defaultPolicyRetries);
                deadLetterPolicy.Configure("subscription", subscription);
                receiver.DeadLetterPolicy = deadLetterPolicy;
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
            dispatcher = new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), new PubSubClientFactory(settings, null), setupInfrastructure: false, NullLogger<GooglePubSubMessageDispatcher>.Instance);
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

        public ManualErrorQueueMove? ErrorQueue { get; set; }

        public SubscriptionRetentionPolicy? RetentionPolicy { get; set; }

        public SubscriptionDeadLetterPolicy? DeadLetterPolicy { get; set; }

        public string Id { get; } = id;

        public string ReceiveAddress { get; } = receiveAddress;

        public ISubscriptionManager? Subscriptions { get; } = new NoSubscriptions();

        public Task<ProcessingOutcome> Deliver(PubsubMessage message, int deliveryAttempt = 0, CancellationToken cancellationToken = default) => processor!.Process("subscription", message, deliveryAttempt, cancellationToken);

        public Task Initialize(PushRuntimeSettings limitations, OnMessage onMessage, OnError onError, CancellationToken cancellationToken = default)
        {
            processor = new MessageProcessor(ReceiveAddress, onMessage, onError, criticalErrorAction, NullLogger.Instance, ErrorQueue!, RetentionPolicy, deadLetterPolicy: DeadLetterPolicy);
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