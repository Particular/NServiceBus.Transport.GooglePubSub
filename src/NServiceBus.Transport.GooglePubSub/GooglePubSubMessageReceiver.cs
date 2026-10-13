namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using NServiceBus.Extensibility;
using NServiceBus.Transport;

sealed class GooglePubSubMessageReceiver : IMessageReceiver
{
    readonly GooglePubSubTransportSettings settings;
    readonly Action<string, Exception, CancellationToken> criticalErrorAction;
    readonly PubSubClientFactory factory;

    // In-memory failure counting for now, same approach as the SQL Server/PostgreSQL and MSMQ transports
    // TODO look at alternatives ((delivery_attempt + dead-letter topic)) as it's imprecise when scaled out across instances.
    readonly ConcurrentDictionary<string, int> processingFailures = new(StringComparer.Ordinal);

    // One pump per subscription: the endpoint's own queue, plus one per event type subscribed to
    // (added/removed by the subscription manager via AddSubscriptionPump/StopSubscriptionPump).
    // All of them feed the same onMessage/onError delegates below. Lazy<Task<...>>, same pattern as
    // the dispatcher's publisher cache: two event types can resolve to the same topic (e.g. a
    // concrete event subscribed to directly and also via Topology.SubscribeTo<TBase, TConcrete>()),
    // so SubscribeAll's parallel Subscribe calls can race to start a pump for the same subscription
    // id - GetOrAdd makes only one of them actually build and start it.
    readonly ConcurrentDictionary<string, Lazy<Task<SubscriberClient>>> subscriberClients = new(StringComparer.Ordinal);

    // SubscribeAll (triggered by the pipeline's auto-subscribe step) can run before StartReceive is
    // called by the host - subscriptions requested at that point are recorded here and only start
    // pumping once StartReceive actually runs. Once started, AddSubscriptionPump/StopSubscriptionPump
    // take effect immediately (covers the rarer case of an endpoint calling Subscribe/Unsubscribe
    // at runtime, after the receiver is already up).
    readonly ConcurrentBag<string> pendingSubscriptionIds = [];
    volatile bool started;

    OnMessage? onMessage;
    OnError? onError;

    public GooglePubSubMessageReceiver(string id, string receiveAddress, GooglePubSubTransportSettings settings, Action<string, Exception, CancellationToken> criticalErrorAction, bool usePublishSubscribe, PubSubEventTopology topology, bool setupInfrastructure, PubSubClientFactory factory)
    {
        Id = id;
        ReceiveAddress = receiveAddress;
        this.settings = settings;
        this.criticalErrorAction = criticalErrorAction;
        this.factory = factory;
        Subscriptions = usePublishSubscribe ? new GooglePubSubSubscriptionManager(settings, receiveAddress, topology, this, setupInfrastructure, factory) : null;
    }

    public string Id { get; }

    public string ReceiveAddress { get; }

    public ISubscriptionManager? Subscriptions { get; }

    public Task Initialize(PushRuntimeSettings limitations, OnMessage onMessage, OnError onError, CancellationToken cancellationToken = default)
    {
        this.onMessage = onMessage;
        this.onError = onError;
        return Task.CompletedTask;
    }

    public async Task StartReceive(CancellationToken cancellationToken = default)
    {
        started = true;

        List<string> subscriptionIds = [ReceiveAddress, .. pendingSubscriptionIds];
        pendingSubscriptionIds.Clear();

        await Task.WhenAll(subscriptionIds.Select(id => StartPump(id, cancellationToken))).ConfigureAwait(false);
    }

    /// <summary>
    /// Starts pumping the given subscription if the receiver is already running, otherwise records
    /// it to be started once <see cref="StartReceive"/> runs. Called by the subscription manager.
    /// </summary>
    internal Task AddSubscriptionPump(string subscriptionId, CancellationToken cancellationToken = default)
    {
        if (!started)
        {
            pendingSubscriptionIds.Add(subscriptionId);
            return Task.CompletedTask;
        }

        return StartPump(subscriptionId, cancellationToken);
    }

    /// <summary>
    /// Stops pumping the given subscription, if it's currently running. Called by the subscription manager.
    /// </summary>
    internal async Task StopSubscriptionPump(string subscriptionId, CancellationToken cancellationToken = default)
    {
        if (subscriberClients.TryRemove(subscriptionId, out var pump))
        {
            var subscriberClient = await pump.Value.ConfigureAwait(false);

            await subscriberClient.StopAsync(new SubscriberClient.ShutdownOptions
            {
                Timeout = TimeSpan.FromSeconds(15)
            }, cancellationToken).ConfigureAwait(false);
        }
    }

    Task StartPump(string subscriptionId, CancellationToken cancellationToken) =>
        subscriberClients.GetOrAdd(subscriptionId, _ => new Lazy<Task<SubscriberClient>>(() => BuildAndStartPump(subscriptionId, cancellationToken))).Value;

    async Task<SubscriberClient> BuildAndStartPump(string subscriptionId, CancellationToken cancellationToken)
    {
        var subscriptionName = SubscriptionName.FromProjectSubscription(settings.ProjectId, subscriptionId);

        var subscriberClient = await factory.CreateSubscriberClientAsync(subscriptionName, cancellationToken).ConfigureAwait(false);

        // StartAsync's returned task only completes once the client is stopped (via StopReceive/
        // StopSubscriptionPump); intentionally not awaited here, this method's job is just to get
        // the pump running.
        _ = subscriberClient.StartAsync(HandleMessage);

        return subscriberClient;
    }

    async Task<SubscriberClient.Reply> HandleMessage(PubsubMessage message, CancellationToken cancellationToken)
    {
        var headers = new Dictionary<string, string>(message.Attributes);
        var body = message.Data.Memory;
        var transportTransaction = new TransportTransaction();
        var context = new ContextBag();

        var messageContext = new MessageContext(message.MessageId, headers, body, transportTransaction, ReceiveAddress, context);

        try
        {
            await onMessage!(messageContext, cancellationToken).ConfigureAwait(false);
            processingFailures.TryRemove(message.MessageId, out _);
            return SubscriberClient.Reply.Ack;
        }
        catch (Exception exception) when (exception is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            var failureCount = processingFailures.AddOrUpdate(message.MessageId, 1, (_, count) => count + 1);

            var errorContext = new ErrorContext(exception, headers, message.MessageId, body, transportTransaction, failureCount, ReceiveAddress, context);

            ErrorHandleResult result;
            try
            {
                result = await onError!(errorContext, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
            {
                criticalErrorAction($"Failed to execute recoverability policy for message with native ID: `{message.MessageId}`", ex, cancellationToken);
                return SubscriberClient.Reply.Nack;
            }

            if (result == ErrorHandleResult.Handled)
            {
                processingFailures.TryRemove(message.MessageId, out _);
                return SubscriberClient.Reply.Ack;
            }

            return SubscriberClient.Reply.Nack;
        }
    }

    public async Task StopReceive(CancellationToken cancellationToken = default)
    {
        await Task.WhenAll(subscriberClients.Keys.ToArray().Select(id => StopSubscriptionPump(id, cancellationToken))).ConfigureAwait(false);
        started = false;
    }

    public async Task ChangeConcurrency(PushRuntimeSettings limitations, CancellationToken cancellationToken = default)
    {
        var subscriptionIds = subscriberClients.Keys.ToArray();
        await StopReceive(cancellationToken).ConfigureAwait(false);
        started = true;
        await Task.WhenAll(subscriptionIds.Select(id => StartPump(id, cancellationToken))).ConfigureAwait(false);
    }
}