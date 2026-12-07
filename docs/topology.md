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

An interface or abstract event type has no topic of its own unless an endpoint opts in explicitly:

- Subscribing to one throws unless `Topology.SubscribeTo` maps it, either to a topic or to each concrete type with `SubscribeTo<TEvent, TConcrete>()`. `SubscribeTo<TEvent, TConcrete>()` subscribes to the topics that `SubscribeTo<TConcrete>(topicId)` maps `TConcrete` to, or otherwise to its default topic. A `PublishTo` mapping applies only to publishing. `SubscribeTo<TConcrete, TOther>()` mappings do not apply, so a base type receives each concrete type through its own `SubscribeTo<TEvent, TConcrete>()`. The endpoint resolves these topics when it subscribes, so the order of the calls does not matter.
- Publishing one throws unless `Topology.PublishTo` maps it or `Topology.Publishes` declares it. A declared type publishes to its own default topic. A subscriber receives it with `SubscribeTo<TEvent, TEvent>()`. The exception names the type and both ways to opt in. [Require a mapping or declaration to publish an interface or abstract event type](decisions/2026-12-01-unmapped-interface-publish.md) explains why publishing throws.

`Topology.Publishes` declares that the endpoint publishes an event type, without changing its topic. With installers enabled, the installer creates the topic of each declared event type; see [What the installer creates](#what-the-installer-creates). Endpoint startup validates the topic ID of each declared or mapped event type, with or without installers. [Create event topics at the first publish and during installation](decisions/2026-11-20-event-topic-creation.md) explains the design.

Each subscribing endpoint has one subscription on each event topic, with the ID `{receive address}-{topic ID}`. When that ID exceeds 255 characters, the transport uses `sub-` followed by 16 hexadecimal characters of a SHA-256 hash of the ID.

With installers enabled, the dispatcher creates a missing event topic itself, once per topic, before the first publish to it. It reads the topic first and creates it only when Pub/Sub reports that it does not exist; see [Create event topics at the first publish and during installation](decisions/2026-11-20-event-topic-creation.md). A later publish to the same topic does not check again, even if something deletes it while the endpoint runs. When a publish still finds the topic missing, it throws.

With installers disabled, the dispatcher does not create topics, and a publish to a missing topic throws an `InvalidOperationException` that names the topic and the event type. Deployment must create every event topic the endpoint publishes, including topics for events that have no subscribers yet; see [Provisioning without installers](#provisioning-without-installers).

Subscribing to an event creates the endpoint's subscription on the event topic when it does not exist, whether or not installers are enabled. NServiceBus core does not treat subscriptions as part of installers; see its [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions). The transport reads the subscription first and creates it only when Pub/Sub reports that it does not exist. A subscription that deployment created therefore works without the permission to create subscriptions, because Pub/Sub checks that permission before it checks whether the subscription exists.

An event topic is shared infrastructure, so subscribing creates it only when installers are enabled. With installers disabled and no topic, `SubscribeAll` throws an `InvalidOperationException` that names the topic and the event type, and the receiver does not pull from the subscription. NServiceBus core decides what a failed subscription means; see [failures in `SubscribeAll`](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#failures-in-subscribeall). Automatic subscription at startup logs the exception at `Error` level, and the endpoint keeps starting. A `Subscribe` call from `IMessageSession` throws to the caller.

Unsubscribing stops the local pump and deletes the endpoint's subscription on the event topic, including messages not yet processed, whether or not installers are enabled. It leaves the shared event topic intact, as required by core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions). When deletion fails, `Unsubscribe` throws to the caller, following core's [unsubscribe failure contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#failures-in-unsubscribe). The local pump remains stopped, but the native subscription can still exist. If it does, the endpoint resumes receiving from it on the next restart. The caller can retry `Unsubscribe`; a subscription that no longer exists counts as deleted.

Because the subscription is shared, deleting it affects every instance still pulling from it, whether another instance called `Unsubscribe` or something deleted the native subscription directly, such as infrastructure-as-code replacing it under the same ID. Removing a handler from an endpoint's code deletes nothing: the receiver does not check which handlers are registered, so it keeps pulling from a subscription without a handler until something unsubscribes it. An instance whose subscription is missing keeps retrying for `TimeToWaitBeforeTriggeringCircuitBreaker`, two minutes by default, in case the subscription comes back under the same ID. After that, it stops pulling from the subscription and forgets it, as if it had called `Unsubscribe` itself; see [Stop and deregister a pump whose event subscription was deleted](decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md). A later `Subscribe` call, from auto-subscribe on a restart or while running, creates a new subscription. If recreating the subscription takes longer than the grace period, restart the instances that were running when it was deleted.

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

The installer also creates the topic of each event type declared with `Topology.Publishes` and of each `PublishTo` mapping. It reads each topic first and creates it only when Pub/Sub reports that it does not exist. Endpoints that run only their installers therefore create the topics of the events they publish, as long as they declare or map them. Other event topics are created at the first publish or when subscribing.

Subscribing to an event also creates the event topic when installers are enabled. It creates the endpoint's subscription on the topic whether or not installers are enabled; see [Events](#events).

The installer does not create queues for endpoints that this endpoint sends commands to. Each endpoint creates its own input queue, so start a receiving endpoint with installers before other endpoints send to it.

The installer skips topics and subscriptions that already exist and does not change their settings.

Pub/Sub occasionally does not answer an administration request. When reading or creating a topic, or reading, creating, or deleting a subscription, gets no answer within 20 seconds, the transport sends the request again, up to three attempts in total. This applies to the installer, to the dispatcher when it creates a missing event topic, to the receiver when it reads a subscription's settings before pulling from it, and to subscribing and unsubscribing. A request that got no answer may still have taken effect, so a retry that finds the subscription or topic already created, or the subscription already deleted, succeeds. The client library cannot retry these requests itself, because it applies one deadline to all attempts of a call.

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
- A [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures) needs settings on the subscription, IAM roles, and a subscription of its own; see [Dead-letter topic](#dead-letter-topic).

## Dead-letter topic

A subscription can have a [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures), set with its dead-letter policy. Pub/Sub forwards a message to that topic after `MaxDeliveryAttempts` delivery attempts and removes it from the subscription. The transport does not create or change dead-letter policies, the dead-letter topic, or its subscription. Deployment sets them up as described below. [Honor a dead-letter topic configured on a subscription](decisions/2026-11-18-dead-letter-topic.md) explains the design.

### Delivery attempts

Each delivery uses one attempt. Pub/Sub delivers a message again after each immediate retry and each delayed retry, so a message that keeps failing uses (1 + immediate retries) × (1 + delayed retries) attempts before recoverability moves it to the error queue. With core's default policy of 5 immediate and 3 delayed retries, that is 24. `MaxDeliveryAttempts` accepts 5 to 100, and 0 means 5.

The receiver reads the dead-letter policy from the same `GetSubscription` response as the subscription's retention, at the same times, and caches it the same way; see [Subscription retention](configuration.md#subscription-retention). This includes event subscriptions added while the endpoint runs.

For each subscription with a dead-letter policy, the receiver logs a warning when `MaxDeliveryAttempts` is below the attempts the default recoverability policy needs. The warning names the subscription and that number of attempts, and states that failing messages reach the error queue with fewer retries than configured. To remove it, increase `MaxDeliveryAttempts` on the subscription to that number. The check is a warning, not a startup failure, because a custom recoverability policy can request any number of retries. It uses the default policy's settings even when a custom policy is configured. In raw mode, the host has no recoverability settings, and the receiver skips the check.

On the delivery whose attempt count reaches `MaxDeliveryAttempts`, the transport moves a failing message to the error queue with fault headers instead of retrying it, and logs a warning that names the retry it skipped. With the default policy and `MaxDeliveryAttempts` of 5, a failing message gets 4 immediate retries and no delayed retries. Set `MaxDeliveryAttempts` to at least the number of attempts the policy needs, so that failing messages get every configured retry.

In raw mode, the host has no recoverability policy, and the transport does not act on the last delivery. Pub/Sub forwards a message to the dead-letter topic after `MaxDeliveryAttempts` attempts.

Some releases use an attempt without a failure: a message waiting for a concurrency slot when the endpoint stops, a handler that runs past `MaxAutoLeaseRenewalDuration`, and an acknowledgment that fails. When one of them uses the last attempt, Pub/Sub forwards the message to the dead-letter topic. Set `MaxDeliveryAttempts` above the number the policy needs when endpoints stop often or handlers run close to the renewal cap.

Google describes the attempt count as approximate and forwarding as best effort. Pub/Sub can forward a message after fewer attempts than `MaxDeliveryAttempts`, and the count can drop back, which delays the move to the error queue.

### IAM roles

Pub/Sub forwards a message only when its service account, `service-<project number>@gcp-sa-pubsub.iam.gserviceaccount.com`, has these roles:

- Pub/Sub Publisher (`roles/pubsub.publisher`) on the dead-letter topic
- Pub/Sub Subscriber (`roles/pubsub.subscriber`) on the subscription with the dead-letter policy

Without them, Pub/Sub still counts attempts and keeps delivering the message after `MaxDeliveryAttempts`. The receiver then logs a warning once per subscription that names the roles, and moves each failing message to the error queue once it has used `MaxDeliveryAttempts` attempts.

### Subscription on the dead-letter topic

Attach a subscription to the dead-letter topic before Pub/Sub forwards to it, because Pub/Sub discards a message published to a topic without subscriptions. The transport does not receive from this subscription.

- Set the subscription to never expire. By default a subscription expires after 31 days without subscriber activity, and Pub/Sub deletes its messages with it. Forwarded messages use the expiration policy of this subscription.
- Set its [message retention](https://cloud.google.com/pubsub/docs/subscription-properties#message-retention-duration) to how long forwarded messages must be kept: 10 minutes to 31 days, 7 days by default. Pub/Sub charges [storage fees](https://cloud.google.com/pubsub/pricing#storage-costs) for unacknowledged messages older than one day.
- Optionally, enable [topic message retention](https://cloud.google.com/pubsub/docs/create-topic#enable-topic-message-retention) on the dead-letter topic, up to 31 days. Google states that a subscription can then replay messages published before it was created, which covers messages forwarded while the subscription was missing. This has not been tested with the transport.

Neither setting keeps a message longer than 31 days.

### What reaches the dead-letter topic

Failing messages reach the error queue before Pub/Sub forwards them. The dead-letter topic receives messages whose last attempt a release without a failure used, as listed under [Delivery attempts](#delivery-attempts), and messages the receiver cannot read whose move to the error queue keeps failing; see [Move messages the receiver cannot read to the error queue](decisions/2026-11-18-unreadable-messages.md). A move that succeeds reaches the error queue directly and is never released to Pub/Sub.

Pub/Sub forwards a message with a new message ID and adds the `CloudPubSubDeadLetterSourceSubscription`, `CloudPubSubDeadLetterSourceSubscriptionProject`, `CloudPubSubDeadLetterSourceDeliveryCount`, and `CloudPubSubDeadLetterSourceTopicPublishTime` attributes. The message has no NServiceBus fault headers, does not reach the error queue, and does not appear in ServicePulse. Monitor the dead-letter topic's subscription separately.

### Event subscriptions

Unsubscribing from an event deletes the endpoint's event subscription, and a later `Subscribe` creates it without a dead-letter policy. To keep a dead-letter policy on an event subscription, create the subscription during deployment with the ID described in [Events](#events).

## Provisioning without installers

When installers are disabled, deployment must create every topic listed above and the subscription for each queue, using the same IDs. The IDs follow the [Pub/Sub resource name rules](https://cloud.google.com/pubsub/docs/pubsub-basics#resource_names). Create both resources for each queue, and create the topic of each event the endpoint publishes or subscribes to, including events without subscribers. A publish or subscribe to a missing event topic throws; see [Events](#events). The endpoint creates its event subscriptions when it subscribes. To create an event subscription during deployment instead, for example when the endpoint lacks the permission to create subscriptions or does not subscribe at startup, give it the ID described in [Events](#events). The endpoint then pulls from it when it starts, without calling `Subscribe`. Set each subscription to never expire, and choose its message retention as described in [Subscription retention](configuration.md#subscription-retention). To add a dead-letter topic, see [Dead-letter topic](#dead-letter-topic). A topic created without its subscription loses every message sent to it until the subscription exists, because a new subscription receives only messages published after its creation.

Subscribing and receiving need these permissions, whether or not installers are enabled:

- `pubsub.subscriptions.list` on the project, to find the endpoint's event subscriptions when it starts
- `pubsub.subscriptions.get` on each subscription the endpoint receives from or subscribes to
- `pubsub.subscriptions.consume` on each subscription the endpoint receives from
- `pubsub.subscriptions.create` on the project and `pubsub.topics.attachSubscription` on the event topic, to create an event subscription that does not exist

With installers enabled, installing, publishing, and subscribing also need `pubsub.topics.get` on each event topic that the endpoint declares, maps, publishes, or subscribes to. They need `pubsub.topics.create` on the project only for an event topic that does not exist yet, because the transport reads the topic first and creates it only when Pub/Sub reports that it does not exist.

The Pub/Sub Subscriber role (`roles/pubsub.subscriber`) grants `consume` and `attachSubscription`. The Pub/Sub Viewer role (`roles/pubsub.viewer`) grants `get` and `list`. Of the predefined Pub/Sub roles, only Pub/Sub Editor and Pub/Sub Admin grant `pubsub.subscriptions.create`. See [Pub/Sub roles and permissions](https://cloud.google.com/iam/docs/roles-permissions/pubsub) and [Pub/Sub access control](https://cloud.google.com/pubsub/docs/access-control).

Unsubscribing needs `pubsub.subscriptions.delete` on the event subscription, whether or not installers are enabled. Pub/Sub Editor and Pub/Sub Admin grant it. Without it, `Unsubscribe` throws; see [Events](#events).

A subscription receives messages published as soon as the call that creates it returns. In 30 runs against a Google Cloud project, a new subscription received every message published 0 to 10 seconds after creation, on both new and existing topics.
