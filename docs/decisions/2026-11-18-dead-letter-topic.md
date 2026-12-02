# Honor a dead-letter topic configured on a subscription

## Context

A Pub/Sub subscription can have a [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures), set with `DeadLetterPolicy`. Pub/Sub forwards a message to that topic after `MaxDeliveryAttempts` delivery attempts and removes it from the subscription. The subscriber API has no call that dead-letters a given message. A subscriber can only publish a copy to the dead-letter topic itself; see [Publish to the dead-letter topic directly](#publish-to-the-dead-letter-topic-directly).

The [RPC reference](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1) defines the attempt count as 1 plus the number of nacks plus the number of times the ack deadline expired. A nack is a `ModifyAckDeadline` with a deadline of 0. `MaxDeliveryAttempts` is 5 to 100, and 0 means the default of 5. Google describes the count as approximate and forwarding as best effort. The count can reset to zero, especially for a pull subscription without active subscribers. Pub/Sub forwards messages only when its service account has the publisher role on the dead-letter topic and the subscriber role on the subscription. Google's documentation says it also counts attempts only then, but in [measurements](../appendices/dead-letter-delivery-attempts.md) it counted them without the roles: `delivery_attempt` rose above `MaxDeliveryAttempts` and the message was not forwarded. Each `ReceivedMessage` carries the count in `delivery_attempt`, which is 0 when the subscription has no dead-letter policy. The Pub/Sub emulator supports forwarding but not IAM.

Pub/Sub applies the policy whether or not the transport knows about it. The transport uses up delivery attempts as follows:

| Event | Completion | Attempt |
|---|---|---|
| Immediate retry, when `OnError` returns `RetryRequired` | Nack | Counted |
| Delayed retry, see [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md) | Ack deadline set to the delay, then expires | Counted, by the definition above; not yet measured |
| Handler runs past `MaxAutoLeaseRenewalDuration` | Ack deadline expires | Counted |
| Message waiting for a concurrency slot when the receiver stops | Nack | Counted |
| Acknowledgment fails after processing | Ack deadline expires | Counted |
| Message the receiver cannot read and the move to the error queue succeeds, see [Move messages the receiver cannot read](2026-11-18-unreadable-messages.md) | Ack | Not counted |
| Message the receiver cannot read and the move to the error queue keeps failing, see [Move messages the receiver cannot read](2026-11-18-unreadable-messages.md) | Ack deadline set to 10 s, then expires | Counted |

Core's default policy uses 5 immediate retries and 3 delayed retries. A message that keeps failing gets up to (1 + 5) × (1 + 3) = 24 delivery attempts before core moves it to the error queue. With the default `MaxDeliveryAttempts` of 5, Pub/Sub forwards the message during its immediate retries. It then has no fault headers, does not reach the error queue, and does not appear in ServicePulse. The transport does not read the dead-letter policy, so a user who adds a dead-letter topic, for example because their platform team requires one on every subscription, gets this behavior without any warning.

## Decision

The transport supports a dead-letter topic that the user configures on a subscription. It does not create or change dead-letter policies, and it does not create or check the dead-letter topic's subscription. The user who configures the dead-letter topic also sets up its subscription, following Google's setup and the topology documentation. Immediate and delayed retries keep releasing the message to Pub/Sub, as they do today. When Pub/Sub would not deliver the message again, the transport moves it to the error queue instead of releasing it.

- When it reads a subscription before starting its pump, the receiver also reads `DeadLetterPolicy`. It already reads the subscription to configure retention.
- A delivery is the last one when the subscription has a dead-letter policy and `delivery_attempt` is at least `MaxDeliveryAttempts`. `SubscriptionPump` passes `delivery_attempt` to `MessageProcessor`, which marks the last delivery in the `TransportTransaction`. The check uses "at least" rather than "equal", because without the roles Pub/Sub keeps delivering the message with higher counts; every such delivery is then a last delivery.
- On the last delivery, the transport's recoverability behavior replaces an immediate retry or a delayed retry with core's move to the error queue, so core adds the fault headers. It logs a warning that names the message, the subscription, `MaxDeliveryAttempts`, and the retry it did not perform, and advises increasing `MaxDeliveryAttempts` on the subscription to the value the startup check computes. The behavior already replaces delayed retries that the transport cannot schedule in the same way.
- When `delivery_attempt` is greater than `MaxDeliveryAttempts`, Pub/Sub has not forwarded the message after its last attempt. The receiver logs a warning once per subscription that names the subscription and the roles Pub/Sub's service account needs.
- Satellites bypass the recoverability pipeline. On the last delivery, `MessageProcessor` moves a satellite message to the error queue when `OnError` returns `RetryRequired` or requests a delayed retry, and builds the fault headers itself, as `SubscriptionRetentionPolicy` already does for satellite delayed retries that cannot be scheduled.
- At startup, the receiver logs a warning for each subscription whose `MaxDeliveryAttempts` is less than (1 + immediate retries) × (1 + delayed retries) of core's default policy, 24 with the defaults. The warning states that failing messages reach the error queue with fewer retries than configured, and advises increasing `MaxDeliveryAttempts` on the subscription to that value. It is a warning because a custom recoverability policy can request any number of retries.
- Core's move to the error queue is otherwise unchanged. The transport never publishes to the dead-letter topic itself.

Implemented in [pull request #56](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/56).

## Consequences

- With core's default policy and the default `MaxDeliveryAttempts` of 5, a failing message gets 4 immediate retries and no delayed retries, then reaches the error queue with fault headers on its fifth delivery. With `MaxDeliveryAttempts` of 24 or more, it gets every retry the default policy requests. The startup warning and the warning on each move tell the user which applies.
- Moving to the error queue before the configured retries are used up contradicts core's statement that the configured number of retries is a minimum; see [counting failures](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#counting-failures). The transport accepts this because the user chose `MaxDeliveryAttempts`, and the alternative is that Pub/Sub forwards the message without fault headers.
- With a dead-letter policy, the last-delivery check bounds the number of attempts across all endpoint instances. A message whose in-memory retry state is lost, for example because another instance receives it, can no longer retry until subscription retention expires; see [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md). Without a dead-letter policy, retry state keeps its current limits.
- Releases that are not failures still use delivery attempts: a nack during a stop, an expiry at the lease renewal cap, and an expiry after a failed acknowledgment. When such a release uses the last attempt, Pub/Sub forwards the message to the dead-letter topic without fault headers. The startup threshold has no spare attempt for them; users who stop endpoints often or run handlers near the cap set `MaxDeliveryAttempts` higher.
- A stop nacks every message waiting for a concurrency slot, up to nine times the concurrency limit on each subscription, because each stream prefetches up to ten times the limit; see [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md). `ChangeConcurrency` stops every pump, so automatic rate limiting nacks these messages when it lowers the concurrency and again when it restores it. Each such nack uses an attempt of a message that may already have failed, which brings it closer to forwarding without fault headers.
- Whether a delivery is the last one is approximate. Google describes the count as best effort, and in the measurements it dropped back from 3 to 1 once. A count that drops back only delays the last delivery. Pub/Sub can forward a message after fewer attempts than `MaxDeliveryAttempts`, which the transport cannot detect, or deliver it after the transport has moved it to the error queue, in which case the error queue gets a duplicate only if the acknowledgment also failed.
- The transport reads `delivery_attempt` only to compare it with `MaxDeliveryAttempts`. The [measurements](../appendices/dead-letter-delivery-attempts.md) against Google Cloud show that a nack, an expired ack deadline, and a delayed retry each add one attempt, that extending the ack deadline adds none, and that Pub/Sub forwarded each message after the delivery whose count equaled `MaxDeliveryAttempts`.
- A subscription whose dead-letter policy lacks the roles moves every failing message to the error queue once it has used `MaxDeliveryAttempts` attempts, and logs the warning about the roles. Without the check, the message would keep cycling until subscription retention expires.
- The startup threshold reads core's undocumented setting key for immediate retries, in addition to the delayed retry keys that `AckDeadlineDelayedRetry.ValidateConfiguration` already reads. `DelayedRetriesConfigurationOverMax_FailsAtStartup` guards those keys; a similar test guards the new one.
- The receiver's design does not change. Immediate retries stay nacks, `RetryStateTracker` keeps the immediate failure count, and the scale-out imprecision noted in `MessageProcessor` remains for subscriptions without a dead-letter policy.
- Messages in the dead-letter topic do not appear in ServicePulse. Users must attach a subscription to the dead-letter topic and monitor it; Pub/Sub loses messages published to a topic without subscriptions. The topology documentation states this.
- Google's [dead-letter documentation](https://cloud.google.com/pubsub/docs/handling-failures) recommends no retention for the dead-letter topic, but its general settings apply, and the topology documentation recommends them:
  - Set the dead-letter topic's subscription to never expire. A subscription expires after 31 days without subscriber activity by default, and Pub/Sub deletes its messages with it. A dead-letter subscription that is read only after a failure fits that pattern, and Google states that forwarded messages use the expiration policy of that subscription.
  - Set the subscription's [message retention](https://cloud.google.com/pubsub/docs/subscription-properties#message-retention-duration) to how long failures must be kept: 10 minutes to 31 days, 7 days by default. Pub/Sub charges storage for unacknowledged messages older than one day.
  - Optionally enable [topic message retention](https://cloud.google.com/pubsub/docs/create-topic#enable-topic-message-retention) on the dead-letter topic, up to 31 days. Google states that it lets a subscription replay messages published before the subscription was created, which covers messages forwarded while the subscription was missing. This has not been tested.
  - Neither setting keeps a message longer than 31 days.
- When an endpoint unsubscribes from an event, the subscription manager deletes the event subscription, and a later `Subscribe` creates it without a dead-letter policy. The topology documentation states this. Users who need a policy on event subscriptions create them during deployment.
- `docs/topology.md` describes the supported configuration: the attempt threshold, the IAM roles, a subscription on the dead-letter topic, and its expiration and retention. `docs/configuration.md` describes the startup warning.
- In raw mode, the host has no recoverability policy and `HostSettings.CoreSettings` is `null`, so the receiver computes no required-attempts value and never marks a last delivery. The transport takes no action on it; Pub/Sub applies the dead-letter policy on its own, the same as when the transport does not read the policy at all. The missing-roles warning still applies, because it does not depend on core settings.

## Alternative approaches

### Tell users not to add a dead-letter topic

The topology documentation would tell users not to add a dead-letter topic, and the transport would not read the dead-letter policy. This needs no code change. Rejected because Pub/Sub applies a configured policy regardless of the guidance, and some organizations require a dead-letter topic on every subscription. The transport would silently forward messages during their immediate retries.

### Let Pub/Sub forward the message on its last delivery

The transport would only add the startup warning and leave the last delivery to Pub/Sub. Rejected because the forwarded message has no fault headers and does not appear in ServicePulse, so the user loses the exception that caused the failure.

### Run immediate retries in memory

Core lets a transport [run an immediate retry in memory](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#acting-on-the-result) by calling `OnMessage` again without releasing the message. Immediate retries would then use no delivery attempts: the default policy would need 4 attempts and fit within the default `MaxDeliveryAttempts` of 5, and the immediate failure count would be exact across instances.

Rejected because it changes the receive design for every subscription, including those without a dead-letter policy, to solve a problem that only subscriptions with one have. `MaxAutoLeaseRenewalDuration` would need a new meaning. Restarting the lease for each retry lets a failing message hold a lease and a concurrency slot for up to (1 + immediate retries) × the cap, 72 hours at the 12-hour maximum, which has not been tested against Google Cloud, and retention can expire during the retries without a warning. Keeping one lease per delivery bounds the hold time but needs a way to skip the remaining immediate retries when the lease is used up, and gives slow, failing handlers fewer retries. Both variants also need stop handling for retry loops in progress.

### Use delivery_attempt as the failure count

`delivery_attempt` survives redelivery to another instance, which an in-memory count does not. Rejected because it counts every redelivery, including stops and lease expiries, and it includes delayed retries, which core requires to restart the immediate failure count. It exists only when a dead-letter policy is set, so the transport would need two ways of counting. The last-delivery check uses it only as a bound.

### Publish to the dead-letter topic directly

The transport could publish a message it cannot read, or every message core moves to the error queue, to the dead-letter topic itself. This avoids waiting for `MaxDeliveryAttempts` and does not depend on Pub/Sub's IAM roles. Rejected for now because the endpoint would need publish permission on the dead-letter topic, the transport would have to imitate the `CloudPubSubDeadLetterSource*` attributes, and failures would leave ServicePulse unless the transport also forwards them back. Worth revisiting if users ask for an option that sends failures to the dead-letter topic instead of the error queue.

### Configure the dead-letter topic through the transport

A transport option could create the dead-letter topic and set the policy on the subscriptions the installer creates. Rejected for now because granting roles to Pub/Sub's service account needs IAM permissions that endpoints usually lack, and the installer does not change existing subscriptions, so the option would not apply to most existing deployments.

### Forward to the error queue's topic and convert the dead-letter attributes to fault headers

Users could set the error queue's topic as the dead-letter topic, so that messages Pub/Sub forwards appear in ServicePulse instead of in a topic that someone must monitor separately. ServiceControl reads the error queue through this transport's receiver and rejects a message without `NServiceBus.FailedQ` as a failed import (`FailedMessageFactory` in [ServiceControl](https://github.com/Particular/ServiceControl)), and Pub/Sub adds no NServiceBus fault headers when it forwards.

`PubSubMessageMapper.FromPubsubMessage` could add missing fault headers when it receives a message with the `CloudPubSubDeadLetterSource*` attributes, so ServiceControl accepts it. This needs the following:

- `NServiceBus.FailedQ` would come from `CloudPubSubDeadLetterSourceSubscription`. For a queue, the subscription ID is the queue address. For an event subscription, the ID is per endpoint and event type, so a retry from ServicePulse would publish to a topic that does not exist. The mapper would have to translate the subscription ID to the endpoint's input queue.
- Pub/Sub has no forwarding reason or description for pull subscriptions; `CloudPubSubDeadLetterSourceDeliveryErrorMessage` exists only for export subscriptions. The exception type and message would be fixed text, built from `CloudPubSubDeadLetterSourceDeliveryCount`.
- A message the receiver cannot read, see [Move messages the receiver cannot read](2026-11-18-unreadable-messages.md), fails in the mapper before the conversion runs, so ServiceControl could not read it from the error queue either. Such messages would need a separate dead-letter topic or handling in the mapper.
- Pub/Sub forwards only when its service account has the publisher role on the error queue's topic and the subscriber role on each source subscription. An installer option that sets the error queue's topic as the dead-letter topic would either need IAM permissions that endpoints usually lack, or leave the roles to deployment; see [Configure the dead-letter topic through the transport](#configure-the-dead-letter-topic-through-the-transport).

Rejected for now because of the complexity it adds: the conversion, the event subscription mapping, and the roles on the error queue's topic. Under this decision, failing messages reach the error queue with fault headers before Pub/Sub forwards them, so the only forwarded messages are those whose last attempt was used up by a stop, an expiry at the lease renewal cap, or a failed acknowledgment, and messages the receiver cannot read whose move to the error queue keeps failing; see [Move messages the receiver cannot read](2026-11-18-unreadable-messages.md). Worth revisiting if users ask to see those messages in ServicePulse.
