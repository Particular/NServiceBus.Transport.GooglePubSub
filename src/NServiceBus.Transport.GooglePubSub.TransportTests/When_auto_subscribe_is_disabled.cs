namespace NServiceBus.TransportTests;

using System;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Features;
using global::Transport.GooglePubSub;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NUnit.Framework;

public class When_auto_subscribe_is_disabled
{
    [TestCase(TransportTransactionMode.None)]
    [TestCase(TransportTransactionMode.ReceiveOnly)]
    public async Task Should_only_receive_events_after_manually_subscribing(TransportTransactionMode transactionMode)
    {
        var scenario = await Scenario.Create(transactionMode, installers: true);
        await scenario.CreateTopic(scenario.TopicId);

        await scenario.Run(async (subscriberSession, publisherSession, cancellationToken) =>
        {
            await scenario.AssertSubscriptionMissing(cancellationToken);
            await publisherSession.Publish(new TestEvent { Id = Guid.NewGuid() }, cancellationToken);

            await subscriberSession.Subscribe<TestEvent>(cancellationToken);
            var subscription = await scenario.SubscriberAdmin.GetSubscriptionAsync(scenario.EventSubscriptionName, cancellationToken);
            Assert.That(subscription.Topic, Is.EqualTo(scenario.TopicName.ToString()));
            await scenario.PublishAndAssertReceived(publisherSession, cancellationToken);

            await subscriberSession.Unsubscribe<TestEvent>(cancellationToken);
            await scenario.AssertSubscriptionMissing(cancellationToken);
            await publisherSession.Publish(new TestEvent { Id = Guid.NewGuid() }, cancellationToken);

            await subscriberSession.Subscribe<TestEvent>(cancellationToken);
            await scenario.PublishAndAssertReceived(publisherSession, cancellationToken);
        });
    }

    [TestCase(TransportTransactionMode.None)]
    [TestCase(TransportTransactionMode.ReceiveOnly)]
    public async Task Should_receive_from_precreated_subscription_without_subscribing(TransportTransactionMode transactionMode)
    {
        var scenario = await Scenario.Create(transactionMode, installers: false);
        await scenario.CreateQueue(scenario.SubscriberName);
        await scenario.CreateQueue(scenario.ErrorQueue);
        await scenario.CreateTopic(scenario.TopicId);
        await scenario.CreateSubscription(scenario.TopicId, scenario.EventSubscriptionName);

        await scenario.Run(async (subscriberSession, publisherSession, cancellationToken) =>
        {
            await scenario.PublishAndAssertReceived(publisherSession, cancellationToken);

            await subscriberSession.Unsubscribe<TestEvent>(cancellationToken);
            await scenario.AssertSubscriptionMissing(cancellationToken);
        });
    }

    [TestCase(TransportTransactionMode.None)]
    [TestCase(TransportTransactionMode.ReceiveOnly)]
    public async Task Should_receive_from_earlier_subscription_after_restart(TransportTransactionMode transactionMode)
    {
        var scenario = await Scenario.Create(transactionMode, installers: true);
        await scenario.CreateTopic(scenario.TopicId);

        await scenario.Run(async (subscriberSession, publisherSession, cancellationToken) =>
        {
            await subscriberSession.Subscribe<TestEvent>(cancellationToken);
            await scenario.PublishAndAssertReceived(publisherSession, cancellationToken);
        });

        await scenario.Run((_, publisherSession, cancellationToken) => scenario.PublishAndAssertReceived(publisherSession, cancellationToken));
    }

    sealed class Scenario
    {
        Scenario(TransportTransactionMode transactionMode, bool installers, PublisherServiceApiClient publisherAdmin, SubscriberServiceApiClient subscriberAdmin)
        {
            this.transactionMode = transactionMode;
            this.installers = installers;
            this.publisherAdmin = publisherAdmin;
            SubscriberAdmin = subscriberAdmin;

            var prefix = $"{ConfigureGooglePubSubTransportInfrastructure.Prefix}manual-{Guid.NewGuid():N}";
            TopicId = $"{prefix}-event";
            SubscriberName = $"{prefix}-subscriber";
            publisherName = $"{prefix}-publisher";
            ErrorQueue = $"{prefix}-error";
            TopicName = TopicName.FromProjectTopic(ProjectId, TopicId);
            EventSubscriptionName = SubscriptionName.FromProjectSubscription(ProjectId, $"{SubscriberName}-{TopicId}");
        }

        public string TopicId { get; }
        public string SubscriberName { get; }
        public string ErrorQueue { get; }
        public TopicName TopicName { get; }
        public SubscriptionName EventSubscriptionName { get; }
        public SubscriberServiceApiClient SubscriberAdmin { get; }

        public static async Task<Scenario> Create(TransportTransactionMode transactionMode, bool installers, CancellationToken cancellationToken = default)
        {
            var publisherAdmin = await new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.BuildAsync(cancellationToken);
            var subscriberAdmin = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.BuildAsync(cancellationToken);
            return new Scenario(transactionMode, installers, publisherAdmin, subscriberAdmin);
        }

        public Task CreateTopic(string topicId, CancellationToken cancellationToken = default) =>
            publisherAdmin.CreateTopicAsync(TopicName.FromProjectTopic(ProjectId, topicId), cancellationToken);

        public Task CreateSubscription(string topicId, SubscriptionName subscriptionName, CancellationToken cancellationToken = default) =>
            SubscriberAdmin.CreateSubscriptionAsync(new Subscription
            {
                SubscriptionName = subscriptionName,
                TopicAsTopicName = TopicName.FromProjectTopic(ProjectId, topicId),
                MessageRetentionDuration = Duration.FromTimeSpan(TimeSpan.FromDays(7)),
                ExpirationPolicy = new ExpirationPolicy()
            }, cancellationToken);

        public async Task CreateQueue(string queue, CancellationToken cancellationToken = default)
        {
            await CreateTopic(queue, cancellationToken);
            await CreateSubscription(queue, SubscriptionName.FromProjectSubscription(ProjectId, queue), cancellationToken);
        }

        public async Task Run(Func<IMessageSession, IMessageSession, CancellationToken, Task> test, CancellationToken cancellationToken = default)
        {
            await using var subscriber = CreateEndpoint(SubscriberName, false);
            await using var publisher = CreateEndpoint(publisherName, true);
            var subscriberService = subscriber.GetServices<IHostedService>().OfType<IHostedLifecycleService>().Single();
            var publisherService = publisher.GetServices<IHostedService>().OfType<IHostedLifecycleService>().Single();
            await subscriberService.StartingAsync(cancellationToken);
            await subscriberService.StartAsync(cancellationToken);
            try
            {
                await publisherService.StartingAsync(cancellationToken);
                await publisherService.StartAsync(cancellationToken);
                try
                {
                    await test(subscriber.GetRequiredService<IMessageSession>(), publisher.GetRequiredService<IMessageSession>(), cancellationToken);
                }
                finally
                {
                    await publisherService.StopAsync(CancellationToken.None);
                }
            }
            finally
            {
                await subscriberService.StopAsync(CancellationToken.None);
            }
        }

        public async Task PublishAndAssertReceived(IMessageSession publisherSession, CancellationToken cancellationToken = default)
        {
            var id = Guid.NewGuid();
            await publisherSession.Publish(new TestEvent { Id = id }, cancellationToken);
            await AssertReceived(id, cancellationToken);
        }

        public async Task AssertReceived(Guid id, CancellationToken cancellationToken = default)
        {
            var receivedId = await receivedEvents.Reader.ReadAsync(cancellationToken).AsTask().WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);
            Assert.That(receivedId, Is.EqualTo(id));
        }

        public Task AssertSubscriptionMissing(CancellationToken cancellationToken = default)
        {
            var exception = Assert.ThrowsAsync<RpcException>(async () => await SubscriberAdmin.GetSubscriptionAsync(EventSubscriptionName, cancellationToken));
            Assert.That(exception.StatusCode, Is.EqualTo(StatusCode.NotFound));
            return Task.CompletedTask;
        }

        ServiceProvider CreateEndpoint(string name, bool sendOnly)
        {
            var configuration = new EndpointConfiguration(name);
            configuration.DisableFeature<AutoSubscribe>();
            configuration.UseSerialization<SystemJsonSerializer>();
            configuration.SendFailedMessagesTo(ErrorQueue);
            if (installers)
            {
                configuration.EnableInstallers();
            }

            if (transactionMode == TransportTransactionMode.None)
            {
                configuration.Recoverability().Immediate(retries => retries.NumberOfRetries(0));
                configuration.Recoverability().Delayed(retries => retries.NumberOfRetries(0));
            }

            if (sendOnly)
            {
                configuration.SendOnly();
            }

            var transport = (GooglePubSubTransport)new ConfigureGooglePubSubTransportInfrastructure().CreateTransportDefinition();
            transport.TransportTransactionMode = transactionMode;
            transport.Topology.PublishTo<TestEvent>(TopicId);
            transport.Topology.SubscribeTo<TestEvent>(TopicId);
            configuration.UseTransport(transport);

            var services = new ServiceCollection();
            services.AddSingleton(receivedEvents);
            services.AddNServiceBusEndpoint(configuration);
            return services.BuildServiceProvider();
        }

        static string ProjectId => ConfigureGooglePubSubTransportInfrastructure.ProjectId;

        readonly TransportTransactionMode transactionMode;
        readonly bool installers;
        readonly string publisherName;
        readonly PublisherServiceApiClient publisherAdmin;
        readonly Channel<Guid> receivedEvents = Channel.CreateUnbounded<Guid>();
    }

    public class TestEvent : IEvent
    {
        public Guid Id { get; set; }
    }

    public class Handler(Channel<Guid> receivedEvents) : IHandleMessages<TestEvent>
    {
        public Task Handle(TestEvent message, IMessageHandlerContext context)
        {
            receivedEvents.Writer.TryWrite(message.Id);
            return Task.CompletedTask;
        }
    }
}