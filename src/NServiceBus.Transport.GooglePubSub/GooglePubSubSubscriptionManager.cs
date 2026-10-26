namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax.ResourceNames;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using NServiceBus.Extensibility;
using NServiceBus.Transport;
using NServiceBus.Unicast.Messages;

/// <summary>
/// Creates topics/subscriptions for event types this receiver's endpoint subscribes to, and tells
/// the receiver which subscriptions to pump messages from.
/// </summary>
sealed partial class GooglePubSubSubscriptionManager(GooglePubSubTransportSettings settings, string receiveAddress, PubSubEventTopology topology, GooglePubSubMessageReceiver receiver, bool setupInfrastructure, PubSubClientFactory factory, ILogger logger) : ISubscriptionManager
{
    public Task SubscribeAll(MessageMetadata[] eventTypes, ContextBag context, CancellationToken cancellationToken = default) =>
        Task.WhenAll(eventTypes.Select(eventType => Subscribe(eventType.MessageType, cancellationToken)));

    public Task Unsubscribe(MessageMetadata eventType, ContextBag context, CancellationToken cancellationToken = default) =>
        Unsubscribe(eventType.MessageType, cancellationToken);

    /// <summary>
    /// Finds this endpoint's event subscriptions in the project, including ones that an earlier run or
    /// deployment created, so the receiver pulls from them without a <c>Subscribe</c> call.
    /// </summary>
    public async Task<IReadOnlyCollection<string>> FindExistingSubscriptionIds(CancellationToken cancellationToken = default)
    {
        var subscriberAdmin = await factory.GetSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);
        var subscriptionIds = new List<string>();

        await foreach (var subscription in subscriberAdmin.ListSubscriptionsAsync(ProjectName.FromProject(settings.ProjectId), pageSize: 1000).WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            if (IsOwnSubscription(subscription))
            {
                subscriptionIds.Add(subscription.SubscriptionName.SubscriptionId);
            }
        }

        return subscriptionIds;
    }

    // Matching the ID derived from the subscription's own topic, rather than a prefix, keeps an endpoint
    // named "Sales" from claiming the subscriptions of "Sales-Archive" and covers hashed IDs.
    bool IsOwnSubscription(Subscription subscription) =>
        TopicName.TryParse(subscription.Topic, out var topicName)
        && topicName.ProjectId == settings.ProjectId
        && SubscriptionIdFor(topicName.TopicId) == subscription.SubscriptionName.SubscriptionId;

    async Task Subscribe(Type eventType, CancellationToken cancellationToken)
    {
        // Usually one topic; more than one when eventType is a base/interface type registered for
        // several concrete implementations (Topology.SubscribeTo<TEvent, TConcrete>()) - each gets
        // its own subscription, since Pub/Sub has no notion of a subscription spanning topics.
        var topicIds = topology.GetSubscribeTopics(eventType);

        // Subscriptions are not part of installers, so only topic creation depends on them. See docs/topology.md#events.
        var publisherAdmin = setupInfrastructure ? await factory.GetPublisherAdminAsync(cancellationToken).ConfigureAwait(false) : null;
        var subscriberAdmin = await factory.GetSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);

        await Task.WhenAll(topicIds.Select(topicId => Subscribe(eventType, topicId, publisherAdmin, subscriberAdmin, cancellationToken))).ConfigureAwait(false);
    }

    async Task Subscribe(Type eventType, string topicId, PublisherServiceApiClient? publisherAdmin, SubscriberServiceApiClient subscriberAdmin, CancellationToken cancellationToken)
    {
        var subscriptionId = BuildSubscriptionId(topicId);

        if (publisherAdmin is not null)
        {
            await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, settings.ProjectId, topicId, cancellationToken).ConfigureAwait(false);
        }

        var subscription = await GetOrCreateSubscription(eventType, topicId, subscriptionId, subscriberAdmin, cancellationToken).ConfigureAwait(false);

        await receiver.AddSubscriptionPump(subscriptionId, subscription, cancellationToken).ConfigureAwait(false);
    }

    // Reads before creating, because Pub/Sub checks pubsub.subscriptions.create before it reports AlreadyExists,
    // and a deployment can pre-create the subscription without granting that permission.
    async Task<Subscription> GetOrCreateSubscription(Type eventType, string topicId, string subscriptionId, SubscriberServiceApiClient subscriberAdmin, CancellationToken cancellationToken)
    {
        var subscriptionName = SubscriptionName.FromProjectSubscription(settings.ProjectId, subscriptionId);

        try
        {
            return await subscriberAdmin.GetSubscriptionAsync(subscriptionName, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
        }

        try
        {
            await PubSubInstaller.CreateSubscriptionIfMissing(subscriberAdmin, settings.ProjectId, topicId, subscriptionId, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound && !setupInfrastructure)
        {
            throw new InvalidOperationException($"Cannot subscribe to '{eventType.FullName}' because topic '{topicId}' does not exist in project '{settings.ProjectId}'. Installers are disabled, so subscribing does not create topics. Enable installers, or create the topic during deployment.", ex);
        }

        return await subscriberAdmin.GetSubscriptionAsync(subscriptionName, cancellationToken).ConfigureAwait(false);
    }

    async Task Unsubscribe(Type eventType, CancellationToken cancellationToken)
    {
        var subscriptionIds = topology.GetSubscribeTopics(eventType).Select(BuildSubscriptionId).ToArray();

        await Task.WhenAll(subscriptionIds.Select(subscriptionId => receiver.StopSubscriptionPump(subscriptionId, cancellationToken))).ConfigureAwait(false);

        // Deleted even without installers, because the receiver resumes pulling from any subscription that
        // still exists when the endpoint next starts.
        var subscriberAdmin = await factory.GetSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);

        await Task.WhenAll(subscriptionIds.Select(subscriptionId => DeleteSubscriptionAndLogFailure(subscriberAdmin, subscriptionId, cancellationToken))).ConfigureAwait(false);
    }

    // A missing delete permission is logged per subscription instead of thrown, so one denied delete
    // doesn't hide another, and Unsubscribe still succeeds locally - the pump is already stopped above.
    // The subscription survives and the receiver finds and resumes it on the next restart; see
    // docs/topology.md#events.
    async Task DeleteSubscriptionAndLogFailure(SubscriberServiceApiClient subscriberAdmin, string subscriptionId, CancellationToken cancellationToken)
    {
        try
        {
            await PubSubInstaller.DeleteSubscriptionIfExists(subscriberAdmin, settings.ProjectId, subscriptionId, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.PermissionDenied)
        {
            LogUnsubscribeDeleteFailed(logger, ex, subscriptionId);
        }
    }

    [LoggerMessage(LogLevel.Information, "Could not delete subscription '{SubscriptionId}' because the identity is not authorized to manage subscriptions. The subscription was left in place and keeps receiving events; the endpoint resumes pumping it on the next restart.")]
    static partial void LogUnsubscribeDeleteFailed(ILogger logger, Exception exception, string subscriptionId);

    // Keyed by topic, not event type: a base/interface type can map to several topics, and each
    // needs its own globally-unique Pub/Sub subscription id (subscriptions aren't scoped per-topic
    // the way they are in e.g. Azure Service Bus).
    string BuildSubscriptionId(string topicId)
    {
        var subscriptionId = SubscriptionIdFor(topicId);
        PubSubResourceName.Validate(subscriptionId);
        return subscriptionId;
    }

    string SubscriptionIdFor(string topicId)
    {
        var subscriptionId = $"{receiveAddress}-{topicId}";

        if (subscriptionId.Length <= 255)
        {
            return subscriptionId;
        }

        // Unlike a topic id (shortenable via Topology.PublishTo/SubscribeTo), there's no direct way
        // to override just the subscription id, and renaming the endpoint to shorten receiveAddress
        // has much broader consequences than picking a topic name. Fall back to a deterministic hash
        // instead - the same style Azure Service Bus uses for its own system-generated,
        // no-direct-override names (subscription rule names, hashed to "Rule-{16 hex chars}" past 50
        // chars). The readable parts are dropped entirely rather than partially kept, so the result
        // is guaranteed to fit regardless of how long receiveAddress or topicId are; hashing the full
        // candidate id (not just the topic) keeps it unique per (endpoint, topic) pair.
        var hash = SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(subscriptionId));
        return $"sub-{Convert.ToHexString(hash)[..16].ToLowerInvariant()}";
    }
}