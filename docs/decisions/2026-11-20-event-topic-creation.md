# Create event topics at the first publish and during installation

Implemented in [#58](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/58), [#63](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/63), and [#67](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/67).

## Context

Core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#event-topics) gives a transport no list of the event types an endpoint publishes. It names three places where a transport learns an event type: `SubscribeAll` in a subscriber, the `MulticastTransportOperation` in a publisher's dispatcher, and the transport's own topology configuration, such as a `PublishTo` mapping.

The publisher owns an event topic, but a subscriber usually creates it, because core passes event types to `SubscribeAll` and not to `Initialize`. A subscriber with installers enabled creates the topic when it subscribes. A subscriber with installers disabled cannot create it, so its `SubscribeAll` throws until something else does; see [Events](../topology.md#events). A publisher without a `PublishTo` mapping learns an event type only when its dispatcher receives a `MulticastTransportOperation`, so it can publish before any subscriber has created the topic. Each such publish fails with `NotFound`.

Some publishers set up their infrastructure in a separate step. That step runs installers, either as an installers-only run of the endpoint or by calling `TransportDefinition.Initialize` with `SetupInfrastructure` set to `true` outside an endpoint. It does not publish or subscribe. The running publisher then has installers disabled, often because it lacks the rights to create resources. Without transport support, such a publisher creates its topics with its own administration client and its own copy of the topic naming rule, `{ResourceNamePrefix}events.{full type name}`, project ID discovery, and emulator and service endpoint handling. That copy also misses any `PublishTo` mapping.

Creating a topic does not deliver events published before a subscription exists. The transport creates topics without topic message retention, so Pub/Sub discards a message published to such a topic while it has no subscriptions; see [Topology](../topology.md).

The constraints:

- A setup step that calls `Initialize` directly can pass the transport only what `Initialize` accepts: the transport definition, host settings, receivers, and sending addresses.
- The topic name of an event type must come from one place, so that publisher, subscribers, and setup agree.
- Endpoints that do not declare anything work without extra configuration.

## Decision

### Before the first publish

With installers enabled, the dispatcher makes sure each event topic exists before the first publish to it.

- It reads the topic with `GetTopic` and creates it only when Pub/Sub reports `NotFound`. It ignores `AlreadyExists` from a concurrent creator. Subscribing with installers enabled uses the same method, `PubSubAdmin.EnsureTopicExists`.
- It records the topic only after a check succeeds, and does not check it again in that process. The next publish repeats a failed or canceled check.
- It logs at `Information` level when it creates a topic.
- After the check, a publish that still finds the topic missing throws. [Core's dispatcher contract](https://github.com/Particular/NServiceBus/blob/master/docs/message-dispatchers.md#multicast-operations) allows a transport to skip or throw.
- With installers disabled, the dispatcher does not create topics, and a publish to a missing topic throws an `InvalidOperationException` that names the topic and the event type. Deployment is responsible for the topic, so a missing topic means provisioning is incomplete. A subscriber with installers disabled reports the same missing topic from `SubscribeAll`.
- `Send` never creates a topic. A queue topic without its subscription loses every message sent to it, so a send to a missing queue throws; see [Queues](../topology.md#queues).

### During installation

`PubSubEventTopology` has two methods, `Publishes<TEvent>()` and `Publishes(Type)`. Each declares that the endpoint publishes an event type to the topic it would publish to anyway: the `PublishTo` mapping when there is one, and otherwise the default topic with `ResourceNamePrefix` applied.

- When installers are enabled, `Initialize` creates the topic of each declared event type and of each `PublishTo` mapping, with `PubSubAdmin.EnsureTopicExists`.
- The topology resolves the topic of a declared type in `Initialize`, after `ResourceNamePrefix` is known. A `PublishTo` mapping for the same type applies whether it is configured before or after `Publishes`. `Initialize` validates the topic IDs of declared and mapped event types whether or not installers are enabled, so an invalid name fails at startup.
- `Publishes` accepts an interface or abstract type. For such a type, the declaration is also the opt-in that lets the dispatcher publish it; see [Require a mapping or declaration to publish an interface or abstract event type](2026-12-01-unmapped-interface-publish.md).
- With installers disabled, a declaration has no effect after validation, except that it allows publishing an interface or abstract type.
- The dispatcher still checks a topic before its first publish when installers are enabled, including a topic the installer created in the same process.

A publisher with a separate setup step calls `Publishes` for each event type it publishes when it creates the transport, in both its setup step and its running endpoint. Its setup step then creates the topics.

## Consequences

- After the first publish of an event type, a subscriber can subscribe without permission to create topics.
- A publisher with a separate setup step, or an endpoint that runs only its installers, creates the topics of the events it declares, without an administration client of its own. The topics follow the transport's naming, including `ResourceNamePrefix` and any `PublishTo` mapping. Without a declaration, an installers-only run creates no event topics, because it does not publish or subscribe.
- An endpoint with a `PublishTo` mapping and installers enabled creates the mapped topic at startup. A mapping for an event the endpoint rarely or never publishes produces a topic without subscriptions. This is accepted, because a mapping states that the endpoint publishes the type.
- Declaring is optional. A publisher without installers that does not declare depends on deployment for every event topic, including events without subscribers. This includes a publisher that starts before a subscriber with installers has created the topic.
- A publisher that starts publishing a new event type after its setup step ran has no topic for it until setup runs again. This is accepted, because the same holds for queues the setup step creates.
- Events published before the first subscription still reach no one, whichever side creates the topic, because the transport creates topics without topic message retention. A topic that deployment creates with retention keeps them, but a subscription receives them only after a seek to an earlier time, which the transport does not do; see [Topology](../topology.md).
- Publishing and installing with installers enabled need `pubsub.topics.get` on each event topic, and `pubsub.topics.create` on the project for a topic that is missing; see [Provisioning without installers](../topology.md#provisioning-without-installers). A failed check fails the publish. An identity without these permissions needs installers disabled. An endpoint with input queues already needs `pubsub.topics.create` for its installer, and a declaration only moves a send-only endpoint's requirement from its first publish to startup.
- The first publish to each topic in each process waits for one or two administration calls, and a declared or mapped topic costs one or two more at installation. Many event types published for the first time at once cause one check each. This one-time cost is accepted; [Share one service endpoint between publisher and subscriber clients](2026-10-15-shared-service-endpoint.md) has latency measurements for administration calls.
- Throwing on a missing topic does not prevent message loss: a missing topic has no subscriptions, so Pub/Sub would discard the event anyway. Its value is an error that is harder to miss than a warning.
- A retry of a handler that publishes to a missing topic sends its other outgoing messages again. This is accepted, because `Send` to a missing queue does the same.
- A topic deleted while the endpoint runs is not recreated. Publishes to it throw until the endpoint restarts and creates it again.
- If Pub/Sub reports `NotFound` for a topic the dispatcher just created, that publish throws. From a handler, recoverability retries it. Whether Pub/Sub returns `NotFound` for a new topic has not been measured.

## Alternative approaches

### Publish first, and create the topic when the publish fails

This avoids a check before the first publish to a topic that exists. It is rejected because the dispatcher would then create the topic and publish again after a failure, which adds a retry path inside the dispatcher. Checking first costs one `GetTopic` per topic per process, and recoverability retries a publish that still fails.

### Leave event topics to subscribers

Publishing then needs no topic permissions. It is rejected because publishes fail until a subscriber with installers subscribes, and a subscriber without installers cannot subscribe until something creates the topic.

### Always call `CreateTopic` and ignore `AlreadyExists`

Installers create queue topics this way, and it saves the read. It is rejected because Pub/Sub checks `pubsub.topics.create` before it reports `AlreadyExists`. Publishing to a topic that deployment created would then need that permission, which a send-only endpoint does not otherwise need. On 2026-11-20, an identity with `pubsub.topics.get` and `pubsub.topics.publish` on an existing topic, but without `pubsub.topics.create`, got `PERMISSION_DENIED` from `CreateTopic` on that topic, while `GetTopic` and `Publish` succeeded. This matches [AIP-211](https://google.aip.dev/211), the API design standard Google Cloud services including Pub/Sub are built to: a service checks authorization before validating or acting on a request, and a failed check returns `PERMISSION_DENIED` without revealing whether the resource exists. Pub/Sub's reference docs do not state the ordering, but it follows from a documented rule that applies to every Google Cloud API, not only from this one measurement.

### Skip a publish to a missing topic, with a setting to throw

Azure Service Bus does this with `ThrowOnMissingTopicWhenPublishing`. Skipping lets a publisher run before anything has created the topic, without failing the handler. It is rejected because a missing topic is a provisioning error once both publishers and subscribers with installers create topics, and skipping reports it only as a warning. Skipping saves no events, because a topic without subscriptions discards them.

Such a setting could also turn off topic creation with installers enabled, for an identity without topic permissions. Disabling installers already does this. An endpoint with input queues cannot run installers without `pubsub.topics.create`, because the queue installer calls `CreateTopic`, and Pub/Sub checks that permission before it reports `AlreadyExists`. A send-only endpoint creates no queues, and the dispatcher reads the topic first, so publishing to an existing topic needs only `pubsub.topics.get`.

### Create the topic when building its `PublisherClient`

This puts the client and the topic in one step. It is rejected because `Send` and `Publish` share the client build, and a send to a missing queue must throw.

### A transport method that creates the topics of given event types

For example, a static method that takes connection options and event types. A setup step would call it after creating its queues. It is rejected because it builds clients outside `Initialize`, duplicates the installer path, and serves only setup steps that call `Initialize` directly. A declaration on the topology reuses `Initialize` and also serves endpoints that run only their installers.

### The publisher creates the topics itself

It needs no transport change. It is rejected because each publisher would copy the default topic name, project ID discovery, and emulator handling, and would miss `PublishTo` mappings. A copy of the naming rule also drifts when the transport's rule or the endpoint's topology changes, and the publisher then creates topics that no subscriber uses.

### Use `PublishTo` mappings only

The installer would create mapped topics, and the publisher would map each event type. It needs no new method. It is rejected because `PublishTo` requires a topic ID. The publisher would either pass the default name, which copies the naming rule and has to apply `ResourceNamePrefix` itself, or choose its own names, which makes every subscriber add `SubscribeTo` for each of those events.

### Name the method `PublishTo(Type)`, or accept `IEnumerable<Type>`

`PublishTo(Type, string)` maps a type to a destination, so `PublishTo(Type)` without one reads as an incomplete mapping and suggests it could replace an existing one. A collection overload adds public API that is hard to remove, and a caller with a set of types can loop over it.

### Derive published event types from the types core scans

Core knows the event types in the endpoint's assemblies. It is rejected because the infrastructure setup contract does not pass them to the transport, and the scanned types include events an endpoint only handles, so every subscriber would create topics for events it never publishes.

### Leave the topics to deployment

The transport already requires this without installers. It is rejected as the only answer, because every deployment of such a publisher would need a manual or scripted step that lists its event types and copies the topic naming rule.

### Check declared topics at startup without installers

`Initialize` could read each declared topic and throw or warn when one is missing. It is not part of this decision. It needs `pubsub.topics.get` at startup in every environment, and the dispatcher already throws with the topic and event type on the first publish. It can be added later without changing the declaration API.
