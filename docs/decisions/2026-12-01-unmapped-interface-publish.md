# Require a mapping or declaration to publish an interface or abstract event type

Implemented in [#75](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/75).

## Context

Each concrete event type publishes to its own topic. Pub/Sub has no inheritance between topics, and it discards a message published to a topic without subscriptions; see [Topology](../topology.md#events).

An interface or abstract event type also has a default topic, `events.{full type name}`. A subscriber reaches that topic only through an explicit mapping. Subscribing to an unmapped interface or abstract type throws, because the usual cause is a missing `SubscribeTo<TEvent, TConcrete>()`. Publishing had no such check. An unmapped interface went to its default topic. With installers enabled, the dispatcher created that topic and published to it, and Pub/Sub discarded the event without an error.

NServiceBus core supports publishing interface types, for example `Publish<IMyEvent>(m => ...)` or an instance from `IMessageCreator`. Several core acceptance tests publish an interface and expect a subscriber to receive it. `When_subscribing_to_a_derived_event` publishes a base interface that no endpoint subscribes to, and expects the publish to succeed.

The Azure Service Bus transport's topic-per-event topology publishes and subscribes an unmapped interface to a topic named after it. It offers two options. `ThrowIfUnmappedEventTypes` throws when an endpoint publishes any unmapped event type. A fallback topic routes unmapped events through one shared topic, with subscription filters on type information, which also covers inheritance.

The constraints:

- An event must not be discarded only because its publisher used an interface or abstract type without a mapping.
- Concrete event types keep their behavior.
- A user who publishes interfaces must be able to fix the error without copying the topic naming rule.

## Decision

Publishing an interface or abstract event type throws an `InvalidOperationException` unless `PublishTo` maps it or `Publishes` declares it.

- The dispatcher checks every publish in a batch through `PubSubEventTopology.GetTopicToPublishTo` before it dispatches any operation in the batch. A rejected publish fails on each retry, and checking first keeps those retries from sending the other operations again. The check is not in `GetPublishTopic`, because subscribers resolve `SubscribeTo<TEvent, TConcrete>()` through it, and `SubscribeTo<IMyEvent, IMyEvent>()` must keep working.
- A declared interface or abstract type publishes to its default topic, with `ResourceNamePrefix` applied. A subscriber receives it with `SubscribeTo<TEvent, TEvent>()`.
- The exception names the type, its default topic, and both ways to opt in.
- The check applies whether or not installers are enabled.
- The acceptance test configuration declares the published interface on the publisher endpoint of each core test that publishes one. The core tests are unchanged.

## Consequences

- An unmapped interface or abstract type fails at its first publish instead of being discarded. Inside a handler, the failed publish stops the whole batch and makes core retry the incoming message and then move it to the error queue, so it can be retried after the declaration is added. A publish through `IMessageSession` throws to the caller.
- The check cannot run at startup, because core gives the transport no list of the event types an endpoint publishes. The first publish of each type finds a missing declaration, in a test or in production. This is accepted, because the exception names the fix.
- A user who publishes interfaces adds one line for each interface event. A user coming from the Azure Service Bus transport gets this exception for code that works there.
- A declaration opts in to a topic that receives events only when a subscriber maps it. An event published while no subscriber exists is still discarded, as for a concrete type; see [Create a missing event topic before the first publish to it](2026-11-20-publisher-creates-missing-event-topics.md). This decision removes only the loss that the publisher did not choose.
- With installers enabled, the installer creates the topic of a declared interface or abstract type, as for a concrete type; see [Create the topics of declared published event types during installation](2026-11-26-declare-published-event-types.md).

## Alternative approaches

### Publish an unmapped interface to its default topic

This is the default of the Azure Service Bus transport, and it needs no configuration. It is rejected because events are discarded without an error whenever no subscriber maps the type.

### An opt-in strict mode, like `ThrowIfUnmappedEventTypes`

The default would still discard events, and the users who need the check most would not know to turn it on. The Azure Service Bus option also throws for unmapped concrete types, whose default topics subscribers use without any mapping. Rejected.

### Route unmapped events through a shared topic with subscription filters

This would follow the Azure Service Bus fallback topic and support inheritance without mappings. Pub/Sub subscription filters match message attributes. A filter on `NServiceBus.EnclosedMessageTypes` needs the whole type hierarchy in one attribute value, which Pub/Sub limits to 1,024 bytes, and a hierarchy of full type names can exceed it. One attribute for each type counts against the limit of 100 attributes for each message, which headers already use; see [Carry headers that exceed Pub/Sub attribute limits in the message body](2026-10-31-header-overflow.md). Rejected.

### Relax the subscribe side instead

Subscribing to an unmapped interface would use its default topic, as on Azure Service Bus. Both sides would agree, but publishers would still lose events without an error, and subscribers would lose the error that catches a missing `SubscribeTo<TEvent, TConcrete>()`. Rejected.

### Accept only a `PublishTo` mapping as the opt-in

`PublishTo` requires a topic ID. The user would either copy the default naming rule, including `ResourceNamePrefix`, or choose a name that every subscriber has to map. `Publishes` uses the default topic without either. Rejected.

### Log a warning instead of throwing

The event would still be discarded. Rejected.
