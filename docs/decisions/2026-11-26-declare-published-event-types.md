# Create the topics of declared published event types during installation

Implemented in [#67](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/67).

## Context

Core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#event-topics) gives a transport no list of the event types an endpoint publishes. It names three places where a transport learns an event type: `SubscribeAll` in a subscriber, the `MulticastTransportOperation` in a publisher's dispatcher, and the transport's own topology configuration, such as a `PublishTo` mapping.

The transport uses the first two. Subscribing with installers enabled creates the event topic, and so does the first publish with installers enabled; see [Create a missing event topic before the first publish to it](2026-11-20-publisher-creates-missing-event-topics.md). With installers disabled, a publish to a missing topic throws, and deployment must create the topic.

Neither place helps a publisher that sets up its infrastructure in a separate step. Such a step runs installers, either as an installers-only run of the endpoint or by calling `TransportDefinition.Initialize` with `SetupInfrastructure` set to `true` outside an endpoint. It does not publish or subscribe. The running publisher then has installers disabled, often because it lacks the rights to create resources. Until a subscriber with installers enabled creates a topic, each publish of that event type throws. The publisher knows the event types it publishes, but has no way to give them to the transport.

Without transport support, such a publisher creates the topics itself, with its own administration client and its own copy of the topic naming rule. That code would copy the default topic name `{ResourceNamePrefix}events.{full type name}`, project ID discovery, and emulator and service endpoint handling. It would also miss any `PublishTo` mapping.

The constraints:

- A setup step that calls `Initialize` directly can pass the transport only what `Initialize` accepts: the transport definition, host settings, receivers, and sending addresses.
- The topic name of an event type must come from one place, so that publisher, subscribers, and setup agree.
- Endpoints that do not declare anything must keep their current behavior.

## Decision

`PubSubEventTopology` gets two methods, `Publishes<TEvent>()` and `Publishes(Type)`. Each declares that the endpoint publishes an event type to the topic it would publish to anyway: the `PublishTo` mapping when there is one, and otherwise the default topic with `ResourceNamePrefix` applied.

- When installers are enabled, `Initialize` creates the topic of each declared event type and of each `PublishTo` mapping. It reads each topic first and creates it only when Pub/Sub reports `NotFound`, using `PubSubInstaller.EnsureTopicExists` as the dispatcher and subscriber do.
- The topology resolves the topic of a declared type in `Initialize`, after `ResourceNamePrefix` is known. A `PublishTo` mapping for the same type applies whether it is configured before or after `Publishes`. `Initialize` validates the topic IDs of declared and mapped event types whether or not installers are enabled, so an invalid name fails at startup.
- `Publishes` throws `ArgumentException` for an interface or abstract type, as `SubscribeTo` resolution does for an unmapped one. Pub/Sub topics are per concrete event type, and the default topic of an interface or abstract type has no subscribers unless one subscribes to it explicitly. The rule follows the open decision on publishing an unmapped interface or abstract type and changes with it.
- With installers disabled, a declaration has no effect after validation. The dispatcher behaves as before.
- The dispatcher still checks a topic before its first publish when installers are enabled, including a topic the installer created in the same process.

A publisher calls `Publishes` for each event type it publishes when it creates the transport, in both its setup step and its running endpoint. Its setup step then creates the topics.

## Consequences

- A publisher with a separate setup step creates its event topics without an administration client of its own, and the topics follow the transport's naming, including `ResourceNamePrefix` and any `PublishTo` mapping.
- An endpoint that runs only its installers, for example as a separate deployment step with elevated rights, creates the topics of the events it declares. Core initializes the transport in an installers-only run, but it does not publish or subscribe, so without a declaration that run creates no event topics.
- An endpoint with a `PublishTo` mapping and installers enabled creates the mapped topic at startup instead of at the first publish. A mapping for an event the endpoint rarely or never publishes now produces a topic without subscriptions. This is accepted, because a mapping states that the endpoint publishes the type.
- Installation needs `pubsub.topics.get` on each declared or mapped topic, and `pubsub.topics.create` on the project for a topic that is missing. An endpoint with input queues already needs `pubsub.topics.create` for its installer. A send-only endpoint with installers needed the same permissions at its first publish, so a declaration moves the requirement to startup without widening it.
- Each declared or mapped topic costs one or two administration calls at installation, and one more `GetTopic` at the first publish in the same process. This is accepted; the dispatcher's check stays simple, and [Share one service endpoint between publisher and subscriber clients](2026-10-15-shared-service-endpoint.md) has latency measurements for administration calls.
- Declaring is optional. Endpoints that publish without declaring keep the behavior in [Create a missing event topic before the first publish to it](2026-11-20-publisher-creates-missing-event-topics.md), so a publisher without installers still depends on deployment for every event topic.
- A publisher that starts publishing a new event type after its setup step ran has no topic for it until setup runs again. This is accepted, because the same holds for queues the setup step creates.
- Creating a topic before any subscriber exists does not deliver events published before the first subscription. The installer creates topics without topic message retention, so Pub/Sub discards those events. A topic that deployment creates with retention keeps them, but a subscription receives them only after a seek to an earlier time, which the transport does not do; see [Topology](../topology.md).

## Alternative approaches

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

### Skip a publish to a missing topic with a warning

This would stop a publisher from failing on a missing topic without creating any topic. [Create a missing event topic before the first publish to it](2026-11-20-publisher-creates-missing-event-topics.md#skip-a-publish-to-a-missing-topic-with-a-setting-to-throw) rejects it.
