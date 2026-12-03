namespace NServiceBus.Transport.GooglePubSub;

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
    readonly SubscriptionRetentionPolicy retentionPolicy;
    readonly SubscriptionDeadLetterPolicy deadLetterPolicy;
    readonly ManualErrorQueueMove errorQueueMove;
    readonly GooglePubSubSubscriptionManager? subscriptionManager;

    // One pump per subscription: the endpoint's own queue, plus one per event type subscribed to
    // (added/removed by the subscription manager via AddSubscriptionPump/StopSubscriptionPump).
    // All of them feed the same onMessage/onError delegates below. Lazy<Task<...>>, same pattern as
    // the dispatcher's publisher cache: two event types can resolve to the same topic (e.g. a
    // concrete event subscribed to directly and also via Topology.SubscribeTo<TBase, TConcrete>()),
    // so SubscribeAll's parallel Subscribe calls can race to start a pump for the same subscription
    // id - GetOrAdd makes only one of them actually build and start it.
    readonly ConcurrentDictionary<string, Lazy<Task<SubscriptionPump>>> pumps = new(StringComparer.Ordinal);

    // Subscribe/Unsubscribe can run during StopReceive or ChangeConcurrency. stateLock makes checking
    // running and changing pumps atomic, and is never held across an await.
    readonly object stateLock = new();
    readonly HashSet<string> subscriptionIds = new(StringComparer.Ordinal);
    // Pumps an Unsubscribe call is still draining, so StopReceive waits for them too.
    readonly List<Task> unsubscribeStops = [];
    bool running;

    // Created by Initialize, which core calls before any other receive operation.
    PumpRuntime? runtime;

    public GooglePubSubMessageReceiver(string id, string receiveAddress, GooglePubSubTransportSettings settings, Action<string, Exception, CancellationToken> criticalErrorAction, bool usePublishSubscribe, PubSubEventTopology topology, bool setupInfrastructure, PubSubClientFactory factory, ILogger logger, string errorQueue, IMessageDispatcher dispatcher, DefaultPolicyRetries? defaultPolicyRetries)
    {
        Id = id;
        ReceiveAddress = receiveAddress;
        this.settings = settings;
        this.criticalErrorAction = criticalErrorAction;
        this.factory = factory;
        this.logger = logger;
        errorQueueMove = new ManualErrorQueueMove(errorQueue, dispatcher, TimeProvider.System);
        retentionPolicy = new SubscriptionRetentionPolicy(errorQueueMove, logger, TimeProvider.System);
        deadLetterPolicy = new SubscriptionDeadLetterPolicy(errorQueueMove, logger, defaultPolicyRetries);
        subscriptionManager = usePublishSubscribe ? new GooglePubSubSubscriptionManager(settings, receiveAddress, topology, this, setupInfrastructure, factory) : null;
    }

    public string Id { get; }

    public string ReceiveAddress { get; }

    public ISubscriptionManager? Subscriptions => subscriptionManager;

    public async Task Initialize(PushRuntimeSettings limitations, OnMessage onMessage, OnError onError, CancellationToken cancellationToken = default)
    {
        // One offset for every pump, because clock drift belongs to the machine rather than to one subscription.
        var processor = new MessageProcessor(ReceiveAddress, onMessage, onError, criticalErrorAction, logger, errorQueueMove, new ServerClockOffset(TimeProvider.System), retentionPolicy, deadLetterPolicy);
        runtime = new PumpRuntime(processor, limitations.MaxConcurrency, new SemaphoreSlim(limitations.MaxConcurrency, limitations.MaxConcurrency));

        if (subscriptionManager is null)
        {
            return;
        }

        // Core calls Initialize before any Subscribe or Unsubscribe call, so neither can race with the listing.
        // See docs/topology.md#events.
        var existing = await subscriptionManager.FindExistingSubscriptionIds(cancellationToken).ConfigureAwait(false);
        lock (stateLock)
        {
            subscriptionIds.UnionWith(existing);
        }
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
    /// next <see cref="StartReceive"/> or <see cref="ChangeConcurrency"/> starts it. Called by the subscription manager,
    /// which has already read <paramref name="subscription"/>, so starting the pump does not read it again.
    /// </summary>
    internal Task AddSubscriptionPump(string subscriptionId, Subscription subscription, CancellationToken cancellationToken = default)
    {
        if (!retentionPolicy.IsConfigured(subscriptionId))
        {
            Configure(subscriptionId, subscription);
        }

        lock (stateLock)
        {
            subscriptionIds.Add(subscriptionId);
            return running ? StartPump(subscriptionId, cancellationToken) : Task.CompletedTask;
        }
    }

    /// <summary>
    /// Forgets the subscription and stops pumping it, if it's currently running. Called by the subscription
    /// manager, and by a pump that found its own subscription deleted; see
    /// docs/decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md.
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
    // runtime, runs synchronously under it.
    async Task StartPump(string subscriptionId, CancellationToken cancellationToken)
    {
        var current = runtime ?? throw NotInitialized();
        var lazyPump = pumps.GetOrAdd(subscriptionId, _ => new Lazy<Task<SubscriptionPump>>(() => BuildAndStartPump(subscriptionId, current, cancellationToken)));

        try
        {
            await lazyPump.Value.ConfigureAwait(false);
        }
        catch
        {
            // Remove the faulted entry, if it is still this one, so the next Subscribe call retries.
            pumps.TryRemove(KeyValuePair.Create(subscriptionId, lazyPump));
            throw;
        }
    }

    async Task<SubscriptionPump> BuildAndStartPump(string subscriptionId, PumpRuntime current, CancellationToken cancellationToken)
    {
        var subscriptionName = SubscriptionName.FromProjectSubscription(settings.ProjectId, subscriptionId);
        var client = await factory.GetSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);

        if (!retentionPolicy.IsConfigured(subscriptionId))
        {
            // Read once per subscription, because ChangeConcurrency restarts every pump.
            var subscription = await PubSubAdmin.GetSubscription(client, subscriptionName, cancellationToken).ConfigureAwait(false);
            Configure(subscriptionId, subscription);
        }

        // Only an event subscription can be deleted out from under a healthy instance by another
        // instance's Unsubscribe or a deployment step; the main queue's own subscription has no such
        // benign explanation, so it keeps the existing retry-and-critical-error behavior.
        Action<string, CancellationToken>? subscriptionDeleted = subscriptionId == ReceiveAddress
            ? null
            : (id, ct) => { _ = StopSubscriptionPump(id, ct); };
        var pump = new SubscriptionPump(client, subscriptionName, current.MaxConcurrency, current.ConcurrencyLimiter, current.Processor, criticalErrorAction, logger,
            TimeProvider.System,
            settings.MaxAutoLeaseRenewalDuration ?? SubscriptionPump.DefaultMaxLeaseDuration,
            settings.TimeToWaitBeforeTriggeringCircuitBreaker ?? SubscriptionPump.DefaultCriticalErrorThreshold,
            SubscriptionPump.DefaultKeepAliveInterval,
            subscriptionDeleted);
        pump.Start();

        return pump;
    }

    void Configure(string subscriptionId, Subscription subscription)
    {
        retentionPolicy.Configure(subscriptionId, subscription);
        deadLetterPolicy.Configure(subscriptionId, subscription);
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
            var current = runtime ?? throw NotInitialized();
            runtime = current with { MaxConcurrency = limitations.MaxConcurrency, ConcurrencyLimiter = new SemaphoreSlim(limitations.MaxConcurrency, limitations.MaxConcurrency) };
        }

        await StartPumps(cancellationToken).ConfigureAwait(false);
    }

    InvalidOperationException NotInitialized() => new($"Receiver '{Id}' must be initialized before it starts receiving.");

    // The limiter is replaced on every concurrency change. It is never disposed, because a pump that
    // Unsubscribe is draining can still release the old one, and no wait handle is allocated.
    sealed record PumpRuntime(MessageProcessor Processor, int MaxConcurrency, SemaphoreSlim ConcurrencyLimiter);
}