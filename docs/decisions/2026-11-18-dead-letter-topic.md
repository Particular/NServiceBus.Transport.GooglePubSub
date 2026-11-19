# Honor a dead-letter topic configured on a subscription

## Context

A Pub/Sub subscription can have a [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures), set with `DeadLetterPolicy`. Pub/Sub forwards a message to that topic after `MaxDeliveryAttempts` delivery attempts and removes it from the subscription. The subscriber API has no call that dead-letters a given message.

The [RPC reference](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1) defines the attempt count as 1 plus the number of nacks plus the number of times the ack deadline expired. A nack is a `ModifyAckDeadline` with a deadline of 0. `MaxDeliveryAttempts` is 5 to 100, and 0 means the default of 5. Google describes the count as approximate and forwarding as best effort. The count can reset to zero, especially for a pull subscription without active subscribers. Pub/Sub counts attempts only when its service account, `service-{project-number}@gcp-sa-pubsub.iam.gserviceaccount.com`, has the publisher role on the dead-letter topic and the subscriber role on the subscription. Each `ReceivedMessage` carries the count in `delivery_attempt`, which is 0 when the subscription has no dead-letter policy. The Pub/Sub emulator supports forwarding but not IAM.

Pub/Sub applies the policy whether or not the transport knows about it. The transport uses up delivery attempts as follows:

| Event | Completion | Attempt |
|---|---|---|
| Immediate retry, when `OnError` returns `RetryRequired` | Nack | Counted |
| Delayed retry, see [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md) | Ack deadline set to the delay, then expires | Counted, by the definition above; not yet measured |
| Handler runs past `MaxAutoLeaseRenewalDuration` | Ack deadline expires | Counted |
| Message waiting for a concurrency slot when the receiver stops | Nack | Counted |
| Acknowledgment fails after processing | Ack deadline expires | Counted |
| Message the receiver cannot read, see [#55](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/55) | Nack | Counted |

Core's default policy uses 5 immediate retries and 3 delayed retries. A message that keeps failing gets up to (1 + 5) × (1 + 3) = 24 delivery attempts before core moves it to the error queue. With the default `MaxDeliveryAttempts` of 5, Pub/Sub forwards the message during its immediate retries. It then has no fault headers, does not reach the error queue, and does not appear in ServicePulse. [Topology](../topology.md#provisioning-without-installers) therefore tells users not to add a dead-letter topic. A user who adds one anyway, or whose platform team requires one, gets this behavior without a warning.

Core lets a transport [run an immediate retry in memory](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#acting-on-the-result) by calling `OnMessage` again without releasing the message. The attempts then add up against the native lease; see [long-running handlers](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#long-running-handlers).

The Azure Service Bus transport uses its native dead-letter queue for messages it cannot read. It also offers `MoveErrorsToAzureServiceBusDeadLetterQueue`, which replaces core's move to the error queue with dead-lettering, and `AutoForwardDeadLetteredMessagesToErrorQueue`, because ServiceControl does not read dead-letter queues.

## Decision

The transport supports a dead-letter topic that the user configures on a subscription. It does not create or change dead-letter policies.

- Immediate retries run in memory. When `OnError` returns `RetryRequired`, `MessageProcessor` calls `OnMessage` again with the original headers, without completing the message. The lease renewal loop keeps extending the message's ack deadline, up to `MaxAutoLeaseRenewalDuration` in total. Immediate retries then use no delivery attempts, whether or not the subscription has a dead-letter topic.
- The immediate failure count is a local count of the in-memory attempts. `RetryStateTracker` keeps only the delayed retry state.
- When it reads a subscription before starting its pump, the receiver also reads `DeadLetterPolicy`. It already reads the subscription to configure retention.
- When the subscription has a dead-letter policy, the receiver logs a warning if `MaxDeliveryAttempts` is less than the number of delayed retries in core's default policy plus 2: one for the first delivery and one spare for a stop, a lease cap, or a failed acknowledgment. The check is a warning because a custom recoverability policy can request any number of delayed retries.
- When the subscription has a dead-letter policy, a message the receiver cannot read is nacked so that Pub/Sub forwards it. When `delivery_attempt` on that message is 0, the receiver logs a warning that Pub/Sub is not counting attempts, which points to missing IAM roles, and moves the message to the error queue instead. Without a dead-letter policy, the message moves to the error queue as proposed in [#55](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/55).
- Core's move to the error queue is unchanged. The transport never publishes to the dead-letter topic itself.

## Consequences

- With core's default policy, a failing message uses 4 delivery attempts, within the default `MaxDeliveryAttempts` of 5, and reaches the error queue with fault headers.
- Pub/Sub forwards a message that the receiver cannot read after `MaxDeliveryAttempts` attempts, with the `CloudPubSubDeadLetterSource*` attributes that identify the source subscription. The endpoint needs no permission on the dead-letter topic. Each attempt before forwarding is logged; the receiver logs below `Error` until the last attempt so a policy of 100 attempts does not produce 100 error entries.
- Messages in the dead-letter topic do not appear in ServicePulse. Users must attach a subscription to the dead-letter topic and monitor it; Pub/Sub loses messages published to a topic without subscriptions. The topology documentation states this.
- A message holds its concurrency slot during its immediate retries. With 5 immediate retries of a handler that fails quickly, the cost is small. With a slow handler, the slot is held for up to 6 handler runs. The transport accepts this; core makes the same allowance for in-memory retries.
- All immediate retries of a message run on the instance that received it. The immediate failure count is exact, and no longer restarts when Pub/Sub redelivers to another instance or when the LRU cache evicts the entry. This removes the scale-out imprecision noted in `MessageProcessor`.
- Immediate retries no longer pass through Pub/Sub's subscription retry policy. A subscription with an exponential backoff retry policy delays only delayed retries and other redeliveries.
- The `delivery_attempt` check for missing IAM roles relies on behavior the Pub/Sub documentation does not state. It must be verified against Google Cloud before the transport depends on it, because the emulator does not support IAM. If the field is not 0 when roles are missing, the receiver cannot detect the problem, and a message that it cannot read is redelivered until subscription retention expires. The topology documentation lists the required roles as a mitigation.
- A user can still set `MaxDeliveryAttempts` below the startup check, or use a custom policy with more delayed retries. Pub/Sub then forwards a message before recoverability finishes. The startup warning names the subscription and the required value.
- When an endpoint unsubscribes from an event, the subscription manager deletes the event subscription, and a later `Subscribe` creates it without a dead-letter policy. The topology documentation states this. Users who need a policy on event subscriptions create them during deployment.
- `docs/topology.md` changes from "do not add a dead-letter topic" to the supported configuration: the attempt budget, the IAM roles, and a subscription on the dead-letter topic. `docs/configuration.md` describes the startup warning. [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md) and [Receive via StreamingPull](2026-10-20-streaming-pull.md) change where they describe immediate retries as nacks.

## Alternative approaches

### Keep telling users not to add a dead-letter topic

Immediate retries stay as nacks, and the documentation keeps its guidance. This needs no code change. Rejected because Pub/Sub applies a configured policy regardless of the guidance, and some organizations require a dead-letter topic on every subscription. The transport would silently forward messages during their immediate retries.

### Require a high MaxDeliveryAttempts instead of in-memory immediate retries

Users would set `MaxDeliveryAttempts` to at least (1 + immediate retries) × (1 + delayed retries), 24 for the default policy, and the transport would warn below that. This keeps immediate retries spread across instances and through Pub/Sub's retry policy. Rejected because the maximum of 100 caps the policies that fit: 9 immediate and 9 delayed retries already need 100. The count is approximate, so a policy near the cap can still lose a message to the dead-letter topic.

### Use delivery_attempt as the failure count

`delivery_attempt` survives redelivery to another instance, which an in-memory count does not. Rejected because it counts every redelivery, including stops and lease expiries, and it includes delayed retries, which core requires to restart the immediate failure count. It exists only when a dead-letter policy is set, so the transport would need two ways of counting. In-memory immediate retries make the count exact without it.

### Publish to the dead-letter topic directly

The transport could publish a message it cannot read, or every message core moves to the error queue, to the dead-letter topic itself, as the Azure Service Bus transport's opt-in does. This avoids waiting for `MaxDeliveryAttempts` and does not depend on Pub/Sub's IAM roles. Rejected for now because the endpoint would need publish permission on the dead-letter topic, the transport would have to imitate the `CloudPubSubDeadLetterSource*` attributes, and failures would leave ServicePulse unless the transport also forwards them back. Worth revisiting if users ask for an opt-in like `MoveErrorsToAzureServiceBusDeadLetterQueue`.

### Configure the dead-letter topic through the transport

A transport option could create the dead-letter topic and set the policy on the subscriptions the installer creates. Rejected for now because granting roles to Pub/Sub's service account needs IAM permissions that endpoints usually lack, and the installer does not change existing subscriptions, so the option would not apply to most existing deployments.

## Open questions

### Use delivery_attempt as a lower bound for the delayed retry count

This decision keeps delayed retry state in `RetryStateTracker`, so the limits described in [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md) remain: an instance without the message's snapshot restarts the delayed retry count, and a message that moves between instances can retry until subscription retention expires.

When the subscription has a dead-letter policy, `delivery_attempt` survives redelivery to another instance. With immediate retries in memory, a delivery attempt after the first one is a delayed retry or a redelivery that was not a failure, such as a nack during a stop, an expiry at the lease renewal cap, or an expiry after a failed acknowledgment. An instance without a snapshot could start the delayed retry count from `delivery_attempt - 1` instead of 0, which bounds the number of delayed retries across instances.

`delivery_attempt` cannot replace the snapshot:

- It is 0 on subscriptions without a dead-letter policy, which includes every subscription the installer creates.
- Google describes it as approximate and best effort, and it can reset to zero.
- Redeliveries that were not failures count, so a message can get fewer delayed retries than configured.
- Core reads the count from the `NServiceBus.Retries` header and checks `NServiceBus.Retries.Timestamp`. The transport would have to write `NServiceBus.Retries` from `delivery_attempt` and has no source for the timestamp without the snapshot.

Before deciding, measure against Google Cloud whether a delayed retry, which lets a non-zero ack deadline expire, increments `delivery_attempt` by exactly one, and how the value behaves when several instances receive the same message.
