# Topology

The transport maps NServiceBus queues and events onto Pub/Sub topics and subscriptions. Only subscriptions store messages. A topic forwards each published message to the subscriptions that exist at that moment. When a topic has no subscriptions, Pub/Sub accepts the publish and discards the message, without returning an error.

A new subscription receives only [messages published after it is created](https://cloud.google.com/pubsub/docs/subscription-overview). Pub/Sub keeps messages on the topic only when [topic message retention](https://cloud.google.com/pubsub/docs/create-topic#enable_message_retention) is enabled, which is off by default. With it enabled, [seeking](https://cloud.google.com/pubsub/docs/replay-overview) a new subscription to an earlier time delivers retained messages published before the subscription existed. The transport does not enable topic retention and does not seek.

## Native resources

The transport maps its resources to the categories in NServiceBus core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#native-resources):

| Core category | Pub/Sub resources | Creation |
|---|---|---|
| Endpoint infrastructure | Topic and subscription for each input queue, including instance-specific and satellite queues | When installers are enabled |
| Shared infrastructure | Event topics, and the topic and subscription for each registered sending queue, such as the error and audit queues | When installers are enabled |
| Subscriptions | Each endpoint's subscription on an event topic | When subscribing, whether or not installers are enabled |

A Pub/Sub subscription that stores messages for an input, error, or audit queue is part of that queue's infrastructure. The separate event subscriptions are the resources that `Subscribe` and `Unsubscribe` manage.

## Resource name prefix

`GooglePubSubTransportOptions.ResourceNamePrefix`, when set, is prepended to every queue address except a topic ID passed explicitly to `PublishTo`/`SubscribeTo`. As a result, multiple deployments can share one Pub/Sub project without their resource names colliding.

Because an explicit `PublishTo`/`SubscribeTo` topic ID skips the prefix, it must not equal a queue address this endpoint sends to or receives on. Queues and event topics share one flat Pub/Sub namespace; a topic cannot be both a queue's own topic, with one subscription its installer owns, and a multi-subscriber event topic at the same time.

`ToTransportAddress` applies the prefix for a destination core resolves by routing. Core's "already resolved address" APIs (`SetDestination`, `OverridePublicReturnAddress`, `ForwardCurrentMessageTo`, and the string overload of `AuditProcessedMessagesTo`) build a destination directly, without calling `ToTransportAddress`. The dispatcher applies the prefix to every queue destination a second time, idempotently, so these reach the same prefixed address regardless of which path produced the string. Azure Service Bus and SQS apply their own equivalent prefix the same way, for the same reason.

Core hands the transport the error queue and every other registered sending address, such as the audit queue, as plain strings too (`ReceiveSettings.ErrorQueue` and the `sendingAddresses` parameter of `TransportDefinition.Initialize`), with no call to `ToTransportAddress` either. The transport applies the prefix to these when it builds its own list of queues to install, so the native topic and subscription it creates for the error and audit queues match what the dispatcher sends to. Azure Service Bus and SQS do the same for their own installers.

## Queues

A queue is a topic and a subscription with the same ID. The dispatcher publishes to the topic, and the receiver pulls from the subscription. A queue address has the form `{qualifier}.{base address}-{discriminator}`, and each part except the base address is optional.

Sending to a queue whose topic does not exist throws. Sending to a queue whose topic exists without its subscription succeeds, and the message is lost.

## Events

Each concrete event type publishes to its own topic. The default topic ID is `events.{full type name}`. `Topology.PublishTo` and `Topology.SubscribeTo` override it. The publisher and every subscriber must map an event type to the same topic.

Each subscribing endpoint has one subscription on each event topic, with the ID `{receive address}-{topic ID}`. When that ID exceeds 255 characters, the transport uses `sub-` followed by 16 hexadecimal characters of a SHA-256 hash of the ID.

With installers enabled, the dispatcher creates a missing event topic itself, once per topic, before the first publish to it. It reads the topic first and creates it only when Pub/Sub reports that it does not exist; see [Create a missing event topic before the first publish to it](decisions/2026-11-20-publisher-creates-missing-event-topics.md). A later publish to the same topic does not check again, even if something deletes it while the endpoint runs. When a publish still finds the topic missing, it throws.

With installers disabled, the dispatcher does not create topics, and a publish to a missing topic throws an `InvalidOperationException` that names the topic and the event type. Deployment must create every event topic the endpoint publishes, including topics for events that have no subscribers yet; see [Provisioning without installers](#provisioning-without-installers).

A publish that throws from a handler sends the incoming message through recoverability. The dispatcher sends a handler's outgoing operations concurrently, so the other operations may already have reached Pub/Sub, and each retry sends them again. A publish from `IMessageSession` throws to the caller, and nothing retries it.

Subscribing to an event creates the endpoint's subscription on the event topic when it does not exist, whether or not installers are enabled. NServiceBus core does not treat subscriptions as part of installers; see its [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions). The transport reads the subscription first and creates it only when Pub/Sub reports that it does not exist. A subscription that deployment created therefore works without the permission to create subscriptions, because Pub/Sub checks that permission before it checks whether the subscription exists.

An event topic is shared infrastructure, so subscribing creates it only when installers are enabled. With installers disabled and no topic, `SubscribeAll` throws an `InvalidOperationException` that names the topic and the event type, and the receiver does not pull from the subscription. NServiceBus core decides what a failed subscription means; see [failures in `SubscribeAll`](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#failures-in-subscribeall). Automatic subscription at startup logs the exception at `Error` level, and the endpoint keeps starting. A `Subscribe` call from `IMessageSession` throws to the caller.

Unsubscribing stops the local pump and deletes the endpoint's subscription on the event topic, including messages not yet processed, whether or not installers are enabled. It leaves the shared event topic intact, as required by core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions). When deletion fails, `Unsubscribe` throws to the caller, following core's [unsubscribe failure contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#failures-in-unsubscribe). The local pump remains stopped, but the native subscription can still exist. If it does, the endpoint resumes receiving from it on the next restart. The caller can retry `Unsubscribe`; a subscription that no longer exists counts as deleted.

The receiver pulls from each event subscription separately. When the endpoint starts, the receiver lists the subscriptions in the project and pulls from every subscription whose ID matches the ID above for its topic. A subscription created by an earlier run or by deployment therefore keeps delivering events after a restart, even when the endpoint does not call `Subscribe`. While the endpoint runs, subscribing and unsubscribing start and stop pulls. NServiceBus core sets the rules for this, including receiving from existing subscriptions without a `Subscribe` call, in its [message receiver contract](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#subscriptions).

The receiver matches a subscription by its ID and its topic, without consulting `Topology`. Core passes the endpoint's event types only to `SubscribeAll`, so they are not known when the receiver lists subscriptions at startup. When an endpoint changes the topic an event type maps to, it keeps pulling from its subscription on the previous topic. `Unsubscribe` deletes only the subscriptions for the current mapping. To stop receiving from the previous topic, delete that subscription during deployment.

Event types that map to the same topic share the endpoint's one subscription on that topic. Pub/Sub delivers every message to each subscription, so a second subscription on the same topic would deliver each event twice. Unsubscribing from any of these event types deletes the shared subscription, and the endpoint stops receiving all of them until it subscribes again. The deletion discards messages that the subscription held but the endpoint had not yet processed. The endpoint never receives events of any of these types published before it subscribes again, because a new subscription receives only messages published after its creation.

Listing requires the `pubsub.subscriptions.list` permission on the project. The receiver reads the list in pages of up to 1,000 subscriptions, so startup takes longer in a project with many subscriptions, including those of other endpoints.

## What the installer creates

When installers are enabled, the transport creates a topic and a subscription for each of these queues:

- the endpoint's input queues
- the error queue
- each queue core registers for sending, such as the audit queue

Creating a subscription for a sending queue means a message sent before that queue's real owner ever starts is retained rather than discarded; if the owner is renamed, retired, or never deployed, the subscription keeps accumulating unread messages until they age out at the message retention duration.

Subscribing to an event also creates the event topic when installers are enabled. It creates the endpoint's subscription on the topic whether or not installers are enabled; see [Events](#events).

The installer does not create queues for endpoints that this endpoint sends commands to. Each endpoint creates its own input queue, so start a receiving endpoint with installers before other endpoints send to it.

The installer skips topics and subscriptions that already exist and does not change their settings.

## Subscription settings

The transport sets these properties on every subscription it creates, including event subscriptions created without installers. It leaves the other properties at the Pub/Sub defaults. A subscription created with other tools, such as the console, `gcloud`, or Terraform, gets the Pub/Sub defaults unless it sets them explicitly.

| Property | Pub/Sub default | Transport |
|---|---|---|
| [Message retention duration](https://cloud.google.com/pubsub/docs/subscription-properties#message-retention-duration) | 7 days (10 minutes to 31 days) | 7 days |
| [Expiration period](https://cloud.google.com/pubsub/docs/subscription-properties#expiration_period) | 31 days without subscriber activity | Never expires |
| [Acknowledgment deadline](https://cloud.google.com/pubsub/docs/subscription-properties#ack_deadline) | 10 seconds (10 to 600 seconds) | 30 seconds |
| [Retry policy](https://cloud.google.com/pubsub/docs/subscription-properties#retry_policies) | Retry immediately | Default |
| [Dead-letter topic](https://cloud.google.com/pubsub/docs/subscription-properties#dead_letter_topic) | None | Default |
| [Retain acknowledged messages](https://cloud.google.com/pubsub/docs/subscription-properties#retain-acknowledged-messages) | Off | Default |

- Message retention counts from the publish time. When it passes, Pub/Sub can discard a message whether or not it was acknowledged. The transport checks the remaining retention before each delayed retry; see [Subscription retention](configuration.md#subscription-retention). When subscription retention exceeds one day, Pub/Sub charges [storage fees](https://cloud.google.com/pubsub/pricing#storage-costs) for unacknowledged messages older than one day, unless the topic already retains them.
- Pub/Sub deletes an expired subscription together with the messages it holds. Messages published between the deletion and the creation of a new subscription are also lost.
- The receiver sets its own ack deadline on each StreamingPull stream and extends it while a handler runs, up to `MaxAutoLeaseRenewalDuration`. The subscription's ack deadline therefore does not limit handler time. NServiceBus core asks transports to expose this cap as a setting; see [long-running handlers](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#long-running-handlers). See also [lease management](https://cloud.google.com/pubsub/docs/lease-management) and [Receive via StreamingPull](decisions/2026-10-20-streaming-pull.md).
- A [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures) forwards a message after a number of delivery attempts, 5 by default. Each immediate and delayed retry counts as a delivery attempt, so Pub/Sub can forward a message before recoverability moves it to the error queue.

## Provisioning without installers

When installers are disabled, deployment must create every topic listed above and the subscription for each queue, using the same IDs. The IDs follow the [Pub/Sub resource name rules](https://cloud.google.com/pubsub/docs/pubsub-basics#resource_names). Create both resources for each queue, and create the topic of each event the endpoint publishes or subscribes to, including events without subscribers. A publish or subscribe to a missing event topic throws; see [Events](#events). The endpoint creates its event subscriptions when it subscribes. To create an event subscription during deployment instead, for example when the endpoint lacks the permission to create subscriptions or does not subscribe at startup, give it the ID described in [Events](#events). The endpoint then pulls from it when it starts, without calling `Subscribe`. Set each subscription to never expire, choose its message retention as described in [Subscription retention](configuration.md#subscription-retention), and do not add a dead-letter topic. A topic created without its subscription loses every message sent to it until the subscription exists, because a new subscription receives only messages published after its creation.

Subscribing and receiving need these permissions, whether or not installers are enabled:

- `pubsub.subscriptions.list` on the project, to find the endpoint's event subscriptions when it starts
- `pubsub.subscriptions.get` on each subscription the endpoint receives from or subscribes to
- `pubsub.subscriptions.consume` on each subscription the endpoint receives from
- `pubsub.subscriptions.create` on the project and `pubsub.topics.attachSubscription` on the event topic, to create an event subscription that does not exist

With installers enabled, publishing and subscribing also need `pubsub.topics.get` on each event topic. They need `pubsub.topics.create` on the project only for an event topic that does not exist yet, because the transport reads the topic first and creates it only when Pub/Sub reports that it does not exist.

The Pub/Sub Subscriber role (`roles/pubsub.subscriber`) grants `consume` and `attachSubscription`. The Pub/Sub Viewer role (`roles/pubsub.viewer`) grants `get` and `list`. Of the predefined Pub/Sub roles, only Pub/Sub Editor and Pub/Sub Admin grant `pubsub.subscriptions.create`. See [Pub/Sub roles and permissions](https://cloud.google.com/iam/docs/roles-permissions/pubsub) and [Pub/Sub access control](https://cloud.google.com/pubsub/docs/access-control).

Unsubscribing needs `pubsub.subscriptions.delete` on the event subscription, whether or not installers are enabled. Pub/Sub Editor and Pub/Sub Admin grant it. Without it, `Unsubscribe` throws; see [Events](#events).

A subscription receives messages published as soon as the call that creates it returns. In 30 runs against a Google Cloud project, a new subscription received every message published 0 to 10 seconds after creation, on both new and existing topics.
