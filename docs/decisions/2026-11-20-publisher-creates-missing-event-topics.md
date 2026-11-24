# Create a missing event topic before the first publish to it

Implemented in [#58](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/58). [#63](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/63) removed `ThrowOnMissingTopicWhenPublishing` and made a publish to a missing topic throw with installers disabled.

## Context

Core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#event-topics) gives a transport no list of the event types an endpoint publishes. The publisher owns an event topic, but a subscriber usually creates it, because core passes event types to `SubscribeAll` and not to `Initialize`. Without a `PublishTo` mapping, a publisher learns an event type only when its dispatcher receives a `MulticastTransportOperation`, so it can publish before any subscriber has created the topic.

Installers do not create event topics; see [What the installer creates](../topology.md#what-the-installer-creates). A subscriber with installers enabled creates the topic when it subscribes. Until then, every publish fails with `NotFound`. A subscriber with installers disabled cannot create the topic, so its `SubscribeAll` throws until something else does; see [Events](../topology.md#events).

Creating the topic does not deliver events published before a subscription exists. Pub/Sub discards a message published to a topic without subscriptions.

## Decision

With installers enabled, the dispatcher makes sure each event topic exists before the first publish to it.

- It reads the topic with `GetTopic` and creates it only when Pub/Sub reports `NotFound`. It ignores `AlreadyExists` from a concurrent creator. Subscribing with installers enabled uses the same method, `PubSubInstaller.EnsureTopicExists`.
- It records the topic only after a check succeeds, and does not check it again in that process. The next publish repeats a failed or canceled check.
- It logs at `Information` level when it creates a topic.
- After the check, a publish that still finds the topic missing throws. [Core's dispatcher contract](https://github.com/Particular/NServiceBus/blob/master/docs/message-dispatchers.md#multicast-operations) allows a transport to skip or throw.
- With installers disabled, the dispatcher does not create topics, and a publish to a missing topic throws an `InvalidOperationException` that names the topic and the event type. Deployment is responsible for the topic, so a missing topic means provisioning is incomplete. A subscriber with installers disabled reports the same missing topic from `SubscribeAll`.
- `Send` never creates a topic. A queue topic without its subscription loses every message sent to it, so a missing queue keeps throwing; see [Queues](../topology.md#queues).

## Consequences

- After the first publish of an event type, a subscriber can subscribe without permission to create topics.
- Events published before the first subscription still reach no one. This is accepted, because Pub/Sub discards them whichever side creates the topic.
- Publishing with installers enabled needs `pubsub.topics.get` on each event topic, and `pubsub.topics.create` for a topic that is missing; see [Provisioning without installers](../topology.md#provisioning-without-installers). A failed check fails the publish. An identity without these permissions needs installers disabled.
- The first publish to each topic in each process waits for one or two administration calls. Many event types published for the first time at once cause one check each. This one-time cost is accepted; [Share one service endpoint between publisher and subscriber clients](2026-10-15-shared-service-endpoint.md) has latency measurements for administration calls.
- With installers disabled, deployment must create the topic of every event the endpoint publishes, including events without subscribers. This includes a publisher without installers that starts before a subscriber with installers has created the topic.
- Throwing does not prevent message loss: a missing topic has no subscriptions, so Pub/Sub would discard the event anyway. It replaces a warning that is easy to miss with an error.
- A publish from `IMessageSession` throws to the caller, and nothing retries it. A publish from a handler sends the incoming message through recoverability. The dispatcher sends a handler's outgoing operations concurrently, so the other operations may already have reached Pub/Sub, and each retry sends them again until the topic exists or the message reaches the error queue. This is accepted: handlers must already tolerate duplicates under at-least-once delivery, and `Send` to a missing queue behaves the same way.
- A topic deleted while the endpoint runs is not recreated. Publishes to it throw until the endpoint restarts and creates it again.
- If Pub/Sub reports `NotFound` for a topic the dispatcher just created, that publish throws, and recoverability retries it. Whether Pub/Sub returns `NotFound` for a new topic has not been measured.

## Alternative approaches

### Publish first, and create the topic when the publish fails

This avoids a check before the first publish to a topic that exists. It is rejected because the dispatcher would then create the topic and publish again after a failure, which adds a retry path inside the dispatcher. Checking first costs one `GetTopic` per topic per process, and recoverability retries a publish that still fails.

### Leave event topics to subscribers

This was the behavior before this decision, and publishing needs no topic permissions. It is rejected because publishes fail and log a warning until a subscriber with installers subscribes, and a subscriber without installers cannot subscribe until something creates the topic.

### Always call `CreateTopic` and ignore `AlreadyExists`

Installers create queue topics this way, and it saves the read. It is rejected because Pub/Sub checks `pubsub.topics.create` before it reports `AlreadyExists`. Publishing to a topic that deployment created would then need that permission, which a send-only endpoint does not otherwise need. On 2026-11-20, an identity with `pubsub.topics.get` and `pubsub.topics.publish` on an existing topic, but without `pubsub.topics.create`, got `PERMISSION_DENIED` from `CreateTopic` on that topic, while `GetTopic` and `Publish` succeeded. This matches [AIP-211](https://google.aip.dev/211), the API design standard Google Cloud services including Pub/Sub are built to: a service checks authorization before validating or acting on a request, and a failed check returns `PERMISSION_DENIED` without revealing whether the resource exists. The ordering is not called out in Pub/Sub's reference docs, but it follows from a documented, cross-API rule rather than from this one measurement alone.

### Skip a publish to a missing topic, with a setting to throw

Azure Service Bus does this with `ThrowOnMissingTopicWhenPublishing`, and this transport had the same setting. Skipping lets a publisher run before anything has created the topic, without failing the handler. It is rejected because a missing topic is a provisioning error once both publishers and subscribers with installers create topics, and skipping reports it only as a warning. Skipping saves no events, because a topic without subscriptions discards them.

The setting also turned off topic creation with installers enabled, for an identity without topic permissions. Disabling installers covers this. An endpoint with input queues cannot run installers without `pubsub.topics.create`, because the queue installer calls `CreateTopic`, and Pub/Sub checks that permission before it reports `AlreadyExists`. A send-only endpoint creates no queues, and the dispatcher reads the topic first, so publishing to an existing topic needs only `pubsub.topics.get`.

### Create the topic when building its `PublisherClient`

This puts the client and the topic in one step. It is rejected because `Send` and `Publish` share the client build, and a missing queue must keep throwing.
