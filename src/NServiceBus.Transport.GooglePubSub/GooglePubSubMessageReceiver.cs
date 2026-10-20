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

    // Subscribe/Unsubscribe can run at any time, including while StopReceive or ChangeConcurrency
    // waits for in-flight handlers. stateLock makes checking running and registering or removing
    // a pump one step, and is never held across an await. subscriptionIds is the set of event
    // subscriptions the endpoint currently wants, so every (re)start pumps exactly that set.
    readonly object stateLock = new();
    readonly HashSet<string> subscriptionIds = new(StringComparer.Ordinal);
    // Pumps an Unsubscribe call is still draining, so StopReceive waits for them too.
    readonly List<Task> unsubscribeStops = [];
    bool running;

    PushRuntimeSettings? limitations;
    MessageProcessor? processor;

    // Shared by every SubscriptionPump this receiver creates - one limit across all of them, not
    // one per subscription. Replaced, not resized, whenever concurrency changes, since
    // SemaphoreSlim's capacity is fixed at construction. Never disposed: a pump being drained by
    // Unsubscribe can still release the old one, and SemaphoreSlim only owns a wait handle when
    // AvailableWaitHandle is used.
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

    public Task StartReceive(CancellationToken cancellationToken = default) => StartPumps(cancellationToken);

    Task StartPumps(CancellationToken cancellationToken)
    {
        Task[] starts;
        lock (stateLock)
        {
            running = true;
            starts = [StartPump(ReceiveAddress, cancellationToken), .. subscriptionIds.Select(id => StartPump(id, cancellationToken))];
        }

        return Task.WhenAll(starts);
    }

    /// <summary>
    /// Records the subscription and starts pumping it if the receiver is running; otherwise the
    /// next <see cref="StartReceive"/> or <see cref="ChangeConcurrency"/> starts it. Called by the subscription manager.
    /// </summary>
    internal Task AddSubscriptionPump(string subscriptionId, CancellationToken cancellationToken = default)
    {
        lock (stateLock)
        {
            subscriptionIds.Add(subscriptionId);
            return running ? StartPump(subscriptionId, cancellationToken) : Task.CompletedTask;
        }
    }

    /// <summary>
    /// Forgets the subscription and stops pumping it, if it's currently running. Called by the subscription manager.
    /// </summary>
    internal Task StopSubscriptionPump(string subscriptionId, CancellationToken cancellationToken = default)
    {
        lock (stateLock)
        {
            subscriptionIds.Remove(subscriptionId);

            if (!pumps.TryRemove(subscriptionId, out var lazyPump))
            {
                return Task.CompletedTask;
            }

            var stop = StopPump(lazyPump, cancellationToken);
            unsubscribeStops.Add(stop);
            _ = stop.ContinueWith(
                completed =>
                {
                    lock (stateLock)
                    {
                        unsubscribeStops.Remove(completed);
                    }
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);

            return stop;
        }
    }

    static async Task StopPump(Lazy<Task<SubscriptionPump>> lazyPump, CancellationToken cancellationToken)
    {
        var pump = await lazyPump.Value.ConfigureAwait(false);
        await pump.Stop(cancellationToken).ConfigureAwait(false);
    }

    // Callers hold stateLock. Everything up to the first await, including GetOrAdd and reading the
    // limiter, runs synchronously under it.
    async Task StartPump(string subscriptionId, CancellationToken cancellationToken)
    {
        var maxConcurrency = limitations!.MaxConcurrency;
        var limiter = concurrencyLimiter!;
        var lazyPump = pumps.GetOrAdd(subscriptionId, _ => new Lazy<Task<SubscriptionPump>>(() => BuildAndStartPump(subscriptionId, maxConcurrency, limiter, cancellationToken)));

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

    async Task<SubscriptionPump> BuildAndStartPump(string subscriptionId, int maxConcurrency, SemaphoreSlim limiter, CancellationToken cancellationToken)
    {
        var subscriptionName = SubscriptionName.FromProjectSubscription(settings.ProjectId, subscriptionId);
        var client = await factory.GetSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);

        var pump = new SubscriptionPump(client, subscriptionName, maxConcurrency, limiter, processor!, logger, settings.MaxAutoLeaseRenewalDuration);
        pump.Start();

        return pump;
    }

    public async Task StopReceive(CancellationToken cancellationToken = default)
    {
        List<Task> stops;
        lock (stateLock)
        {
            running = false;
            stops = [.. unsubscribeStops];

            foreach (var subscriptionId in pumps.Keys)
            {
                if (pumps.TryRemove(subscriptionId, out var lazyPump))
                {
                    stops.Add(StopPump(lazyPump, cancellationToken));
                }
            }
        }

        await Task.WhenAll(stops).ConfigureAwait(false);
    }

    public async Task ChangeConcurrency(PushRuntimeSettings limitations, CancellationToken cancellationToken = default)
    {
        await StopReceive(cancellationToken).ConfigureAwait(false);

        // Core cancels this token when the endpoint stops, then calls StopReceive.
        cancellationToken.ThrowIfCancellationRequested();

        lock (stateLock)
        {
            this.limitations = limitations;
            concurrencyLimiter = new SemaphoreSlim(limitations.MaxConcurrency, limitations.MaxConcurrency);
        }

        await StartPumps(cancellationToken).ConfigureAwait(false);
    }
}