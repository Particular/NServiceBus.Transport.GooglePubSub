# Topology

The transport maps NServiceBus queues and events onto Pub/Sub topics and subscriptions. Only subscriptions store messages. A topic forwards each published message to the subscriptions that exist at that moment. When a topic has no subscriptions, Pub/Sub accepts the publish and discards the message, without returning an error.

## Queues

A queue is a topic and a subscription with the same ID. The dispatcher publishes to the topic, and the receiver pulls from the subscription. A queue address has the form `{qualifier}.{base address}-{discriminator}`, and each part except the base address is optional.

Sending to a queue whose topic does not exist throws. Sending to a queue whose topic exists without its subscription succeeds, and the message is lost.

## Events

Each concrete event type publishes to its own topic. The default topic ID is `events.{full type name}`. `Topology.PublishTo` and `Topology.SubscribeTo` override it. The publisher and every subscriber must map an event type to the same topic.

Each subscribing endpoint has one subscription on each event topic, with the ID `{receive address}-{topic ID}`. When that ID exceeds 255 characters, the transport uses `sub-` followed by 16 hexadecimal characters of a SHA-256 hash of the ID.

The publisher does not create event topics. When an event topic does not exist, the dispatcher logs a warning and skips the publish. Set `ThrowOnMissingTopicWhenPublishing` to throw instead.

Unsubscribing deletes the endpoint's subscription on the event topic, including messages not yet processed.

## What the installer creates

When installers are enabled, the transport creates a topic and a subscription for each of these queues:

- the endpoint's input queues
- the error queue
- each queue core registers for sending, such as the audit queue

Subscribing to an event creates the event topic and the endpoint's subscription on it.

The installer does not create queues for endpoints that this endpoint sends commands to. Each endpoint creates its own input queue, so start a receiving endpoint with installers before other endpoints send to it.

The installer creates subscriptions with:

- a 30-second ack deadline, which the receiver extends while a handler runs
- no expiration policy, so Pub/Sub does not delete an inactive subscription
- seven-day message retention

The installer skips topics and subscriptions that already exist and does not change their settings. See [Subscription retention](configuration.md#subscription-retention) for the retention that receiving subscriptions require.

## Provisioning without installers

When installers are disabled, deployment must create every topic and subscription listed above, using the same IDs. Create both resources for each queue. A topic created without its subscription loses every message sent to it until the subscription exists, because a new subscription receives only messages published after its creation.

A subscription receives messages published as soon as the call that creates it returns. In 30 runs against a Google Cloud project, a new subscription received every message published 0 to 10 seconds after creation, on both new and existing topics.
