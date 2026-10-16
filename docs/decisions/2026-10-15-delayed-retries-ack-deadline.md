# Delay retries by setting the ack deadline of the received message

## Context

NServiceBus enables delayed retries only when the transport reports `SupportsDelayedDelivery`. Its `DelayedRetry` action then dispatches a copy of the failed message with `DelayDeliveryWith`, and expects the transport to deliver that copy after the delay.

Pub/Sub has no per-message scheduled delivery. A subscriber can only postpone redelivery of a message it has received, by setting the message's ack deadline with `ModifyAckDeadline`. We confirmed the following against a Google Cloud project:

- `ModifyAckDeadline` accepts 0 to 600 seconds and rejects 601.
- A 5 s delay redelivered after 5.7 s, and a 10 s delay after 10.7 s.
- Subscription retention is counted from publish time. Pub/Sub drops an unacknowledged message silently when retention expires, even while its lease is held, and does not dead-letter it.
- `delivery_attempt` exists only on subscriptions with a dead-letter policy.

The default recoverability policy uses three delayed retries of 10, 20, and 30 seconds, all well under 600 seconds. Delayed sends and saga timeouts need delays of a year or more, and need a separate mechanism.

`SubscriberClient` acknowledges or nacks a message, but cannot set a deadline for one message. The transport therefore receives with `SubscriberServiceApiClient` (`Pull`, `Acknowledge`, and `ModifyAckDeadline`) and renews leases of in-flight messages itself.

Core's `DelayedRetry.GetRoutingContexts` also raises the notification behind `OnMessageBeingRetried`, logs the retry warning, and sets the `NServiceBus.Retries` and `NServiceBus.Retries.Timestamp` headers on the copy. Core records the delayed retry metric only when the action `is DelayedRetry`. None of this is part of a documented contract.

## Decision

The transport reports `SupportsDelayedDelivery` and supports delayed retries of up to 600 seconds without dispatching a copy.

- A recoverability behavior replaces each `DelayedRetry` with `AckDeadlineDelayedRetry`, a subclass of `DelayedRetry`. A delay over 600 seconds throws `NotSupportedException` instead of being capped.
- `AckDeadlineDelayedRetry` calls the base implementation, so the notification, the log entry, and the metric are unchanged. It stores the delay and a snapshot of all headers on the copy in the `TransportTransaction` and returns no routing contexts, so nothing is dispatched. The snapshot must contain `NServiceBus.Retries` and `NServiceBus.Retries.Timestamp`; no other header is selected by name.
- Satellites bypass the recoverability pipeline, so their delayed retry copies reach the dispatcher. While recoverability runs, the receiver marks the transaction with the receive address, message ID, and next delayed retry attempt. The dispatcher captures a delayed unicast copy only when all three match. It rejects `DoNotDeliverBefore` and requires both retry headers. It stores the same pending retry as the pipeline path without publishing the copy. The receiver removes the marker when recoverability finishes.
- Every subscription pump reads the subscription's retention before starting and requires it to exceed 24 hours. The installer requests seven-day retention but does not change existing subscriptions.
- Before a delayed retry, the transport checks the remaining retention from the message's publish time. It requires more than the rounded retry delay plus a 30-second safety margin. Insufficient remaining retention or a missing publish time sends the message to the error queue.
- The receiver sets the message's ack deadline to the delay, rounded up to whole seconds, instead of acknowledging it.
- Pub/Sub cannot modify a message on redelivery. The receiver keeps immediate failures and the header snapshot in memory per subscription and message ID. On each redelivery, the snapshot replaces the received attributes, so headers core adds, changes, or removes on the copy carry over as a published copy would. Immediate failures restart from zero when a delayed retry is scheduled.
- Delayed sends and saga timeouts throw `NotSupportedException` when they are sent, from a routing behavior. The dispatcher throws the same exception for operations that bypass the pipeline.

Implemented in [pull request #22](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/22).

## Consequences

- Delayed retries need no infrastructure beyond the subscription. Each retry uses `ModifyAckDeadline` without publishing a copy or acknowledging the original. Both approaches receive the full message again. This avoids the copy's publish throughput and upload, not the subscription delivery charge. Publisher batching determines how many publish RPCs are saved. See the [allocation and cost measurements appendix](../appendices/delayed-retry-costs.md) for measured results and the pricing model.
- A recoverability policy that requests a delay over 600 seconds fails: the transport invokes the critical error action and nacks the message with a zero deadline. Pub/Sub redelivers it within seconds, so this repeats in a tight loop until the policy changes. This is accepted because the default policy cannot reach the limit. The exception names the limit and the settings to change.
- [Satellite policies](https://docs.particular.net/nservicebus/satellites/), including the [NServiceBus Gateway's](https://docs.particular.net/nservicebus/gateway/#recoverability), can request delayed retries up to 600 seconds through the dispatcher interception. This also depends on core passing the received transaction and preserving the message ID, destination, and retry headers on the copy. `SatelliteDelayedRetries_RedeliverWithoutPublishingACopy` exercises core's satellite executor with the real dispatcher to guard that dependency. It does not run the Gateway itself. Satellite retry notifications and metrics remain controlled by core's satellite executor, which bypasses the recoverability pipeline.
- The transport depends on undocumented side effects of `DelayedRetry.GetRoutingContexts`. `CoreDelayedRetryContractTests` runs a real endpoint and fails if the notification, the metric, or the retry headers stop appearing, and `AckDeadlineDelayedRetry` throws if the base implementation stops returning the copy it reads. An NServiceBus update that changes this behavior fails the transport's tests instead of breaking production silently.
- Retry state is kept per endpoint instance. If an instance crashes, or Pub/Sub redelivers a message to another instance, the counts restart, so a message can receive more retries than configured before it reaches the error queue. State for a message that never returns to the same instance stays in memory until the process restarts. Both are accepted for now. `delivery_attempt` could replace the in-memory count, but requires a dead-letter policy and is untested under concurrency.
- Reading retention requires `pubsub.subscriptions.get`, including when installers are disabled. Validation covers the input and event subscriptions independently, including subscriptions added at runtime. The transport validates subscription retention without relying on topic retention.
- The main recoverability behavior selects core's move-to-error action when retention is insufficient. Satellites bypass that behavior, so the processor checks captured retries before scheduling them. Its fallback forwards the original message with fault headers, without delay. The processor acknowledges only after that dispatch succeeds; a failure raises a critical error and leaves the original message for redelivery.
- Retention is read at pump startup, not continuously. Long endpoint outages or external reductions in retention can still expire messages. The safety margin cannot guarantee delivery to an unavailable error queue.
- The 24-hour minimum is not a maximum retry lifetime. Core refreshes `NServiceBus.Retries.Timestamp` on each delayed retry; its one-day check measures time since that retry, not since the first failure.
- A lease renewal runs every 5 seconds. It extends a message's lease by 60 seconds at the first tick after the message arrives, then about every 30 seconds, for at most 60 minutes in total. A message's lease is removed before its deadline is set, and the deadline call waits for any renewal batch that is already running, so a renewal cannot shorten or replace a delay.
- Stopping a receiver waits for the Acknowledge or ModifyAckDeadline call of each in-flight message, even when the stop is canceled, so that each message is completed.
- The receiver uses unary `Pull` rather than streaming pull, which Google recommends for high throughput. Throughput under load has not been measured.
- The pull uses the default call settings. A short client-side deadline can cancel a `Pull` after the service has handed it a message, and that message then waits a full ack deadline.
- With `SupportsDelayedDelivery` set, core no longer rejects delayed sends itself, so the transport's routing behavior does it.

## Alternative approaches

### Dispatch a delayed copy through a relay topic

The transport would publish the copy to a relay subscription and hold it with ack-deadline extensions until it is due. It supports any delay, which makes it the likely starting point for delayed sends. It doubles the publish and delivery cost of each retry, and the spike estimated about $20,000 per month for one million one-year timeouts. For retries under 600 seconds it adds cost without adding capability.

### Store delayed messages in Cloud SQL

A poller would dispatch due messages from a table. The spike recommended this for delayed delivery, at about $50 to $260 per month. It would make delayed retries depend on a database for a case the subscription can handle alone.

### Cap delays at 600 seconds

Capping would let custom policies keep running, but would retry earlier than the policy asked without telling anyone. Throwing makes the limit visible.

### Use SubscriberClient

`SubscriberClient` manages leases and flow control, but cannot set a per-message deadline.

### Use Cloud Tasks or a dead-letter chain

Cloud Tasks limits a task to about 1 MB, against Pub/Sub's 10,000,000-byte request limit. A dead-letter chain applies one delay per subscription, not per message. The spike ruled out both.