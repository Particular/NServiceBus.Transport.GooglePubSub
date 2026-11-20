# Create a missing event topic before the first publish to it

## Context

Installers cannot enumerate the event types an endpoint publishes, so they cannot provision event topics the way they provision queues; see [What the installer creates](../topology.md#what-the-installer-creates). Without the topic, a publish has nowhere to land: the simplest design logs a warning and skips the publish (or throws, with `ThrowOnMissingTopicWhenPublishing`), and leaves the topic to come into existence only when some subscriber's installer creates it while subscribing; see [Events](../topology.md#events). That design repeats the same `NotFound` round trip and, with the setting off, the same warning, on every publish until a subscriber happens to subscribe.

The Azure Service Bus transport hit the identical gap - its installers cannot enumerate published events either - and fixed it across two PRs that tried different approaches:

- [#1555](https://github.com/Particular/NServiceBus.Transport.AzureServiceBus/pull/1555), closed without merging: publish first, and on a missing-destination failure, create the topic and retry delivery on the same call. This needed a shared creation task per topic, bounded retry attempts, and a recovery time budget, because a connection that had already seen a 404 could keep reporting the topic missing for several seconds after it started existing. Live checks measured about 11-12 seconds to recover.
- [#1561](https://github.com/Particular/NServiceBus.Transport.AzureServiceBus/pull/1561), merged: check each topic once before ever publishing to it, create it if missing, then publish. One delivery attempt; a `NotFound` right after setup goes to the caller the same as any other dispatch failure, same as [core's message-dispatchers contract](https://github.com/Particular/NServiceBus/blob/master/docs/message-dispatchers.md#multicast-operations) already allows. Measured about 2 seconds.

#1561 won on both latency and simplicity: checking first means a publish is never attempted on a connection that has already cached a stale failure for that topic, and there is no retry/recovery state machine to build or reason about.

Pub/Sub's publish RPC has no equivalent to an AMQP link's per-connection cached failure: each `Publish` call is a stateless request naming the topic, not an attach to a stale link. Even though the specific 11-12-second cost #1555 paid does not apply here, the simplicity argument transfers regardless: the dispatcher already has a "build once per destination, cache forever" idiom (`publishers`, the `Lazy<Task<PublisherClient>>` cache in `GooglePubSubMessageDispatcher`), and the receive side already checks before creating (`topology.md`: "The transport reads the subscription first and creates it only when Pub/Sub reports that it does not exist"). A retry-after-failure design would be the first of its kind in this transport; a check-before-use one would not.

Reading first also limits the permissions publishing needs. Pub/Sub can check `pubsub.topics.create` before it reports `AlreadyExists`, as it does for subscriptions. A publisher that always called `CreateTopic` would then need that permission even for a topic deployment already created. An endpoint that receives nothing, such as a send-only endpoint, creates no queues and does not otherwise need it. Reading first means such a publisher needs only `pubsub.topics.get` for an existing topic, and `pubsub.topics.create` only for a topic that is missing. Subscribing with installers enabled reads the event topic first for the same reason, so publishing and subscribing need the same topic permissions; see [Provisioning without installers](../topology.md#provisioning-without-installers).

Creating the topic does not guarantee a published event is ever delivered. [Topology](../topology.md) already states this for every publish: "When a topic has no subscriptions, Pub/Sub accepts the publish and discards the message, without returning an error." A topic the publisher creates starts with none.

## Decision

`GooglePubSubMessageDispatcher.Publish` ensures its topic exists before the first publish to it, when installers are enabled and `ThrowOnMissingTopicWhenPublishing` is off.

- A second cache, `provisionedEventTopics` (`ConcurrentDictionary<string, Lazy<Task>>`, parallel to the existing `publishers` cache), checks and creates a topic at most once per topic for the dispatcher's lifetime. It calls `PubSubInstaller.EnsureTopicExists`, which subscribing also uses. That method reads the topic with `GetTopic` and creates it only when Pub/Sub reports `NotFound`, ignoring `AlreadyExists` from a concurrent creator.
- A failed creation is not kept: the next publish to the topic replaces the failed entry with a new attempt.
- The shared creation does not use the caller's cancellation token. Each caller can cancel only its own wait, so a canceled publish does not fail concurrent publishes of the same event type. `PubSubClientFactory` builds its administration clients the same way.
- This applies only to `Publish` (multicast), not `Send` (unicast). A missing destination for `Send` means its endpoint's installer never ran; creating that topic without its subscription would silently lose messages instead of surfacing the problem, since [sending to a queue whose topic does not exist throws](../topology.md#queues).
- The dispatcher needs to know whether installers are enabled: `GooglePubSubTransportInfrastructure` passes `HostSettings.SetupInfrastructure` into its constructor.
- The `NotFound` handling already in `Publish` still applies when installers are disabled, when `ThrowOnMissingTopicWhenPublishing` skipped the check above, or when the topic still looks missing immediately after creation.

## Consequences

- A publish to a brand new event type, with installers enabled, creates its topic on the first attempt, rather than leaving every publish skipped until some subscriber's installer happens to create it.
- A subscriber that subscribes after the publisher has already published at least once finds the topic already there, so its `SubscribeAll` only needs to create the subscription.
- This does not retroactively deliver anything: a message published before any subscription exists is discarded by Pub/Sub regardless of which side created the topic.
- A provisioning failure (for example, missing `pubsub.topics.create`) propagates out of `Publish` directly, separate from the `NotFound`-handling `try`/`catch` around the publish call itself, so it is never mistaken for, or swallowed as, a missing destination.
- Creating resources from `Publish` means a project with many event types first published around the same time can see a burst of `CreateTopic` calls, one per topic, each paying the control-plane latency `PubSubInstaller` already pays at install time; see [Share one service endpoint between publisher and subscriber clients](2026-10-15-shared-service-endpoint.md) for measurements. This is a one-time cost per topic, not a per-message one.

## Alternative approaches

### Publish first, create and retry on failure, as ASB's #1555 did

Rejected for the reasons ASB's comparison already gives: a shared creation task, bounded retry attempts, and a recovery budget to build and reason about, for a connection-staleness problem this transport's gRPC-based publish call may not even have. If Pub/Sub's distributed backend turns out to have its own propagation lag after creation, the existing `NotFound` handling in `Publish` already covers a stale failure immediately after setup, the same way ASB's #1561 leaves that case to the caller.

### Never create a missing event topic from `Publish`; always wait for a subscriber

The simplest design, and the one ASB's installers had before #1555 and #1561. Rejected because it repeats the same `NotFound` round trip, and with `ThrowOnMissingTopicWhenPublishing` off, the same warning, on every publish until some subscriber happens to subscribe - and an endpoint that only publishes a given event, with no subscriber ever in the same deployment during this endpoint's lifetime, never gets the topic at all.

### Check and create the topic as part of building its `PublisherClient`

`GetOrCreatePublisher`/`BuildPublisher` already cache one client per destination and are shared by `Send` and `Publish`. Rejected because `Send`'s destinations are queues, and a missing queue must keep throwing rather than being silently created without its subscription; folding topic creation into that shared method would apply it to both without a way to opt a queue out. A second, `Publish`-only cache keeps the two paths independent.
