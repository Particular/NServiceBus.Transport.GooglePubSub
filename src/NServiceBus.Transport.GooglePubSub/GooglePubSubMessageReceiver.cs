namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;
using NServiceBus.Transport;

sealed class GooglePubSubMessageReceiver : IMessageReceiver
{
    readonly GooglePubSubTransportSettings settings;
    readonly Action<string, Exception, CancellationToken> criticalErrorAction;
    readonly PubSubClientFactory factory;
    readonly ILogger logger;

    // One pump per subscription: the endpoint's own queue, plus one per event type subscribed to
    // (added/removed by the subscription manager via AddSubscriptionPump/StopSubscriptionPump).
    // All of them feed the same onMessage/onError delegates below. Lazy<Task<...>>, same pattern as
    // the dispatcher's publisher cache: two event types can resolve to the same topic (e.g. a
    // concrete event subscribed to directly and also via Topology.SubscribeTo<TBase, TConcrete>()),
    // so SubscribeAll's parallel Subscribe calls can race to start a pump for the same subscription
    // id - GetOrAdd makes only one of them actually build and start it.
    readonly ConcurrentDictionary<string, Lazy<Task<SubscriptionPump>>> pumps = new(StringComparer.Ordinal);

    // SubscribeAll (triggered by the pipeline's auto-subscribe step) can run before StartReceive is
    // called by the host - subscriptions requested at that point are recorded here and only start
    // pumping once StartReceive actually runs. Once started, AddSubscriptionPump/StopSubscriptionPump
    // take effect immediately (covers the rarer case of an endpoint calling Subscribe/Unsubscribe
    // at runtime, after the receiver is already up).
    readonly ConcurrentBag<string> pendingSubscriptionIds = [];
    volatile bool started;

    PushRuntimeSettings? limitations;
    MessageProcessor? processor;

    // Shared by every SubscriptionPump this receiver creates - one limit across all of them, not
    // one per subscription. Replaced, not resized, whenever concurrency changes, since
    // SemaphoreSlim's capacity is fixed at construction.
    SemaphoreSlim? concurrencyLimiter;

    public GooglePubSubMessageReceiver(string id, string receiveAddress, GooglePubSubTransportSettings settings, Action<string, Exception, CancellationToken> criticalErrorAction, bool usePublishSubscribe, PubSubEventTopology topology, bool setupInfrastructure, PubSubClientFactory factory, ILogger logger)
    {
        Id = id;
        ReceiveAddress = receiveAddress;
        this.settings = settings;
        this.criticalErrorAction = criticalErrorAction;
        this.factory = factory;
        this.logger = logger;
        Subscriptions = usePublishSubscribe ? new GooglePubSubSubscriptionManager(settings, receiveAddress, topology, this, setupInfrastructure, factory) : null;
    }

    public string Id { get; }

    public string ReceiveAddress { get; }

    public ISubscriptionManager? Subscriptions { get; }

    public Task Initialize(PushRuntimeSettings limitations, OnMessage onMessage, OnError onError, CancellationToken cancellationToken = default)
    {
        this.limitations = limitations;
        concurrencyLimiter = new SemaphoreSlim(limitations.MaxConcurrency, limitations.MaxConcurrency);
        processor = new MessageProcessor(ReceiveAddress, onMessage, onError, criticalErrorAction);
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
        if (pumps.TryRemove(subscriptionId, out var lazyPump))
        {
            var pump = await lazyPump.Value.ConfigureAwait(false);
            await pump.Stop(cancellationToken).ConfigureAwait(false);
        }
    }

    async Task StartPump(string subscriptionId, CancellationToken cancellationToken)
    {
        var lazyPump = pumps.GetOrAdd(subscriptionId, _ => new Lazy<Task<SubscriptionPump>>(() => BuildAndStartPump(subscriptionId, cancellationToken)));

        try
        {
            await lazyPump.Value.ConfigureAwait(false);
        }
        catch
        {
            // A faulted build (e.g. the subscription's retention is too short) must not permanently
            // poison this subscription id - remove it, if it is still the entry that faulted, so the
            // next Subscribe() call gets to try again. Same retry-on-failure approach as
            // PubSubClientFactory's admin-client cache.
            pumps.TryRemove(KeyValuePair.Create(subscriptionId, lazyPump));
            throw;
        }
    }

    async Task<SubscriptionPump> BuildAndStartPump(string subscriptionId, CancellationToken cancellationToken)
    {
        var subscriptionName = SubscriptionName.FromProjectSubscription(settings.ProjectId, subscriptionId);
        var client = await factory.GetSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);

        var pump = new SubscriptionPump(client, subscriptionName, limitations!.MaxConcurrency, concurrencyLimiter!, processor!, logger, settings.MaxAutoLeaseRenewalDuration);
        pump.Start();

        return pump;
    }

    public async Task StopReceive(CancellationToken cancellationToken = default)
    {
        await Task.WhenAll(pumps.Keys.ToArray().Select(id => StopSubscriptionPump(id, cancellationToken))).ConfigureAwait(false);
        started = false;
    }

    public async Task ChangeConcurrency(PushRuntimeSettings limitations, CancellationToken cancellationToken = default)
    {
        var subscriptionIds = pumps.Keys.ToArray();
        await StopReceive(cancellationToken).ConfigureAwait(false);
        this.limitations = limitations;

        // Every pump using the old limiter is stopped by now, so it is safe to replace. SemaphoreSlim
        // cannot be resized in place.
        concurrencyLimiter!.Dispose();
        concurrencyLimiter = new SemaphoreSlim(limitations.MaxConcurrency, limitations.MaxConcurrency);
        started = true;

        // A Subscribe()/Unsubscribe() call can land while started was false, between StopReceive
        // clearing it and the line above - same pending-queue drain as StartReceive, so such a
        // subscription is not silently left pumping nothing.
        List<string> idsToStart = [.. subscriptionIds, .. pendingSubscriptionIds];
        pendingSubscriptionIds.Clear();

        await Task.WhenAll(idsToStart.Select(id => StartPump(id, cancellationToken))).ConfigureAwait(false);
    }
}