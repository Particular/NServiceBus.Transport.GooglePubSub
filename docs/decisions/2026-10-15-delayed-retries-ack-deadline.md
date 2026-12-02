# Delay retries by setting the ack deadline of the received message

## Context

NServiceBus enables delayed retries only when the transport reports `SupportsDelayedDelivery` (see core's [recoverability contract for transports](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md)). Its `DelayedRetry` action then dispatches a copy of the failed message with `DelayDeliveryWith`, and expects the transport to deliver that copy after the delay.

Pub/Sub has no per-message scheduled delivery. A subscriber can only postpone redelivery of a message it has received, by setting the message's ack deadline with `ModifyAckDeadline`. We confirmed the following against a Google Cloud project:

- `ModifyAckDeadline` accepts 0 to 600 seconds and rejects 601.
- A 5 s delay redelivered after 5.7 s, and a 10 s delay after 10.7 s.
- Subscription retention is counted from publish time. Pub/Sub drops an unacknowledged message silently when retention expires, even while its lease is held, and does not dead-letter it.
- `delivery_attempt` exists only on subscriptions with a dead-letter policy.

The default recoverability policy uses three delayed retries of 10, 20, and 30 seconds, all well under 600 seconds. Delayed sends and saga timeouts need delays of a year or more, and need a separate mechanism.

The [subscription pump](2026-10-20-streaming-pull.md) completes each message with `Acknowledge` or `ModifyAckDeadline` and can set any ack deadline when it completes a message.

Core's `DelayedRetry.GetRoutingContexts` also raises the notification behind `OnMessageBeingRetried`, logs the retry warning, and sets the `NServiceBus.Retries` and `NServiceBus.Retries.Timestamp` headers on the copy. Core records the delayed retry metric only when the action `is DelayedRetry`. None of this is part of a documented contract.

## Decision

The transport reports `SupportsDelayedDelivery` and supports delayed retries of up to 600 seconds without dispatching a copy.

- A recoverability behavior replaces each `DelayedRetry` with `AckDeadlineDelayedRetry`, a subclass of `DelayedRetry`.
- A receiving endpoint fails to start when the default policy's last delayed retry exceeds 600 seconds. Send-only endpoints run no recoverability, so the transport skips the check and the recoverability behavior for them. That delay is the number of delayed retries multiplied by the time increase. The check applies even when a custom policy is configured, because custom policies receive the same settings and often call the default policy.
- At runtime, a requested delay over 600 seconds logs a warning and moves the message to the error queue. Core handles a delayed retry that the transport cannot perform the same way, as described in [dispatching from recoverability](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#dispatching-from-recoverability).
- `AckDeadlineDelayedRetry` calls the base implementation, so the notification, the log entry, and the metric are unchanged. It stores the delay and a snapshot of all headers on the copy in the `TransportTransaction` and returns no routing contexts, so nothing is dispatched. Core's contract allows a transport's own `RecoverabilityAction` to leave such a request for the receiver; see [dispatching from recoverability](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#dispatching-from-recoverability). The snapshot must contain `NServiceBus.Retries` and `NServiceBus.Retries.Timestamp`; no other header is selected by name.
- Satellites bypass the recoverability pipeline, so their delayed retry copies reach the dispatcher. While recoverability runs, the receiver marks the transaction with the receive address, message ID, and next delayed retry attempt. The dispatcher captures a delayed unicast copy only when all three match and the operation's `RequiredDispatchConsistency` is `Default`. Core requires an `Isolated` operation to reach its destination even when the attempt that produced it fails; see [NServiceBus: message dispatchers](https://github.com/Particular/NServiceBus/blob/master/docs/message-dispatchers.md#dispatch-consistency). A captured copy is a redelivery of the failed message, so it cannot meet that requirement, and an `Isolated` delayed copy throws like any other delayed send. It rejects `DoNotDeliverBefore` and requires both retry headers. It stores the same pending retry as the pipeline path without publishing the copy. The receiver removes the marker when recoverability finishes.
- Before the first pump for a subscription starts, the receiver reads the subscription's retention. It caches the value for later pump restarts. The installer requests seven-day retention but does not change existing subscriptions.
- Before a delayed retry, the transport checks the remaining retention from the message's publish time. It requires more than the rounded retry delay plus a 30-second safety margin. Insufficient remaining retention or a missing publish time logs a warning and sends the message to the error queue.
- When the transport moves a message to the error queue instead of delaying it, the fault headers describe the handler's exception, and the warning states why the transport did not delay the message.
- The subscription pump sets the message's ack deadline to the delay, rounded up to whole seconds, instead of acknowledging it.
- The subscription pump opens each `StreamingPull` stream with `MaxOutstandingMessages` of ten times the concurrency limit and `MaxOutstandingBytes` of 100,000,000. The receiver's concurrency limiter, not the stream, limits how many handlers run. The renewal cap counts from the start of the handler, so a message waiting for a slot is renewed until it starts.
- Pub/Sub cannot modify a message on redelivery. The receiver keeps immediate failures and the header snapshot per subscription and message ID, in an LRU cache of 1,000 entries like the retry counts of the SQS and RabbitMQ transports. On each redelivery, the snapshot replaces the received attributes, so headers core adds, changes, or removes on the copy carry over as a published copy would. Immediate failures restart from zero when a delayed retry is scheduled, as core [expects for a delayed retry](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#counting-failures).
- Delayed sends and saga timeouts throw `NotSupportedException` when they are sent, from a routing behavior. The dispatcher throws the same exception for operations that bypass the pipeline.

Implemented in [pull request #22](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/22).

## Consequences

- Delayed retries need no infrastructure beyond the subscription. Each retry uses `ModifyAckDeadline` without publishing a copy or acknowledging the original. Both approaches receive the full message again. This avoids the copy's publish throughput and upload, not the subscription delivery charge. Publisher batching determines how many publish RPCs are saved. See the [allocation and cost measurements appendix](../appendices/delayed-retry-costs.md) for measured results and the pricing model.
- A delayed retries configuration that exceeds the limit fails at startup, and the exception names the settings to change. A custom or satellite policy that requests a longer delay at runtime gets fewer retries than it asked for. The message reaches the error queue at the first delay over 600 seconds, and the warning names the limit.
- [Satellite policies](https://docs.particular.net/nservicebus/satellites/), including the [NServiceBus Gateway's](https://docs.particular.net/nservicebus/gateway/#recoverability), can request delayed retries up to 600 seconds through the dispatcher interception. This also depends on core passing the received transaction and preserving the message ID, destination, and retry headers on the copy. `SatelliteDelayedRetries_RedeliverWithoutPublishingACopy` exercises core's satellite executor with the real dispatcher to guard that dependency. It does not run the Gateway itself. Satellite retry notifications and metrics remain controlled by core's satellite executor, which bypasses the recoverability pipeline.
- The startup check reads core's undocumented setting keys for the default delayed retry policy. `DelayedRetriesConfigurationOverMax_FailsAtStartup` fails if core renames them.
- The satellite delayed retry check is the only place the dispatcher reads `RequiredDispatchConsistency`. The transport supports only `TransportTransactionMode.None` and `TransportTransactionMode.ReceiveOnly`, which have no native transaction to enlist a send in. The dispatcher publishes every other operation immediately, whichever value it carries. The values still differ in when core calls `Dispatch`: core batches `Default` operations until the handler pipeline completes and dispatches `Isolated` operations immediately. See [NServiceBus: message dispatchers](https://github.com/Particular/NServiceBus/blob/master/docs/message-dispatchers.md#dispatch-consistency).
- The transport depends on undocumented side effects of `DelayedRetry.GetRoutingContexts`. `CoreDelayedRetryContractTests` runs a real endpoint and fails if the notification, the metric, or the retry headers stop appearing, and `AckDeadlineDelayedRetry` throws if the base implementation stops returning the copy it reads. An NServiceBus update that changes this behavior fails the transport's tests instead of breaking production silently.
- Retry state is kept per endpoint instance, including the delayed retry count, because `NServiceBus.Retries` exists only in the stored header snapshot. Core [reads the delayed retry count](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#reporting-a-failure) from that header and expects the transport to deliver it with the message. Pub/Sub can redeliver a message to any instance connected to the subscription, so a scaled-out endpoint is affected on any delayed retry, not only after a crash:
  - An instance without the message's state processes the original attributes. Both the immediate and the delayed retry counts restart, so a message can receive more retries than configured. Subscription retention, counted from publish time, is the only upper bound.
  - An instance can hold an older snapshot after another instance advanced the message. When the message returns to it, the older snapshot replaces the attributes and the delayed retry count moves backwards.
  - A crash or restart loses the state of every message on that instance.
- The LRU cache bounds the memory used by state for messages that never return to the same instance. When more than 1,000 messages are retrying at once on one instance, the cache evicts the least recently used entries, and those messages also restart their counts.
- Core's contract [accepts an in-memory immediate failure count](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#counting-failures) with the same effects and tells users that the configured number is a minimum. It makes no such allowance for the delayed retry count.
- These limitations are accepted for now. Removing them needs a retry count that survives redelivery to another instance. Publishing a retry copy would carry the headers, but gives up the savings this decision makes. `delivery_attempt` counts deliveries rather than failures, requires a dead-letter policy on the subscription, and is untested under concurrency.
- Reading retention requires `pubsub.subscriptions.get`, including when installers are disabled. The transport reads retention for the input and event subscriptions independently, including subscriptions added at runtime. It uses subscription retention without relying on topic retention.
- The main recoverability behavior selects core's move-to-error action when the delay exceeds 600 seconds or retention is insufficient. Satellites bypass that behavior, so the dispatcher captures their retries regardless of delay, and the processor applies the same two checks before scheduling them. Its fallback forwards the original message with fault headers built from the handler's exception, without delay. The processor acknowledges only after that dispatch succeeds; a failure raises a critical error and leaves the original message for redelivery.
- Retention is read once per subscription when the receiver first starts its pump, not continuously. Long endpoint outages or external reductions in retention can still expire messages. The safety margin cannot guarantee delivery to an unavailable error queue.
- Subscription retention, counted from publish time, is the upper bound on how long a message can retry. Core's one-day check measures time since the previous delayed retry, because `DelayedRetry` refreshes `NServiceBus.Retries.Timestamp` each time. With delays of at most 600 seconds, that check applies only after a long outage.
- The pump removes a message's lease before setting its deadline, and the deadline call waits for any renewal batch that is already running, so a lease renewal cannot shorten or replace a delay.
- With `SupportsDelayedDelivery` set, core no longer rejects delayed sends itself, so the transport's routing behavior does it.
- A message in a delayed retry keeps its place under the stream's `MaxOutstandingMessages` until its deadline expires. Only an acknowledgment or a nack frees the place. A [measurement against Pub/Sub](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/79) used a stream with a limit of two and two unacknowledged messages. A third message was not delivered in the 20 seconds after one of the two got a 30-second ack deadline. The delayed message came back after 44 seconds, before the waiting one. With the limit equal to the concurrency limit, as many failing messages as handler slots stopped all delivery from the subscription. Concurrency drops to one during [automatic rate limiting](https://docs.particular.net/nservicebus/recoverability/#automatic-rate-limiting), so then a single delayed retry was enough. `When_messages_wait_for_delayed_retry` runs this case against Pub/Sub.
- With a limit of ten times the concurrency, delivery stops only when ten times as many messages as handler slots are in a delayed retry on one stream at once. The factor was chosen, not measured. The limit depends on how many messages fail per minute, not on what share of messages fail. With the default policy, a failing message holds its place for at least 60 seconds of delays, so a stream of an 8-slot endpoint reaches the limit at about 80 failing messages a minute, whatever its total throughput. A failure rate of a few percent on a busy subscription, for example during an outage of one dependency, is enough.
- A stream at the limit does not stop for good. A place frees when a failing message succeeds on a retry or core moves it to the error queue after its last delayed retry. In the measurement above, Pub/Sub redelivered the delayed message before the waiting one. If it always does, then while new messages keep failing, the subscription delivers a new message only when a failing one leaves. A higher factor raises this limit and the prefetch described below together.
- The stream also stops at 100,000,000 outstanding bytes, the default of Google's `SubscriberClient`; ten delayed retries of messages near the 10 MB limit reach it.
- An instance holds up to ten times its concurrency limit of messages per subscription while they wait for a slot, and other instances cannot receive them. A backlog therefore spreads less evenly across scaled-out instances than with a limit equal to the concurrency. Each waiting message also costs memory and lease renewal calls. Stopping the endpoint nacks waiting messages, so they are redelivered at once.
- Both limits apply per stream, and the receiver opens one stream for its input queue and one for each event subscription, all sharing one concurrency limiter. The prefetch therefore grows with the number of subscriptions. An 8-slot endpoint with 20 event subscriptions has 21 streams and can hold up to 1,680 outstanding messages, of which at most 8 run, and up to 2,100,000,000 bytes in theory.
- A waiting message has no renewal cap. When every handler hangs, the waiting messages stay leased to that instance until it stops. Counting the cap from receipt instead would expire them after `MaxAutoLeaseRenewalDuration`. With up to nine waiting messages for each slot, that would expire messages that only wait behind handlers taking more than about a ninth of the cap, under 7 minutes by default.

## Alternative approaches

### Dispatch a delayed copy through a relay topic

The transport would publish the copy to a relay subscription and hold it with ack-deadline extensions until it is due. It supports any delay, which makes it the likely starting point for delayed sends. It doubles the publish and delivery cost of each retry, and the spike estimated about $20,000 per month for one million one-year timeouts. For retries under 600 seconds it adds cost without adding capability.

### Store delayed messages in Cloud SQL

A poller would dispatch due messages from a table. The spike recommended this for delayed delivery, at about $50 to $260 per month. It would make delayed retries depend on a database for a case the subscription can handle alone.

### Cap delays at 600 seconds

Capping would let custom policies keep running, but would retry earlier than the policy asked without telling anyone. The startup check and the runtime warning make the limit visible.

### Throw for delays over 600 seconds

Throwing from recoverability raises a critical error and nacks the message with a zero deadline. Pub/Sub redelivers it within seconds, so every affected message repeats the critical error until the policy changes or retention expires. Moving the message to the error queue ends the loop and keeps it available for a retry from ServicePulse.

### Require a minimum subscription retention

A fixed minimum, such as 24 hours, would fail startup for short retention. Delayed retries do not need it, because the transport checks each message's remaining retention before every retry. Core's one-day check limits the time between delayed retries, not the total time a message can retry. A fixed minimum is also unrelated to the configured recoverability policy.

### Keep the stream limit equal to the concurrency limit

The transport would keep `MaxOutstandingMessages = MaxConcurrency` and publish the stall as a known limitation. It prefetches nothing beyond the slots, and spreads a backlog evenly across instances. It was rejected because a few failing messages stop the whole subscription, and other Particular transports move a delayed retry out of the queue, so users do not expect this.

### Reopen the stream when delayed retries fill it

Flow control applies to one stream, so a new stream may start without the delayed messages counted. The pump could count its delayed retries and reconnect before they fill the limit, keeping the limit equal to the concurrency. This depends on service behavior that was not measured, and a reconnect for every few failures adds latency and log noise. Worth measuring if the prefetch above causes problems.

### Use Cloud Tasks or a dead-letter chain

Cloud Tasks limits a task to about 1 MB, against Pub/Sub's 10,000,000-byte request limit. A dead-letter chain applies one delay per subscription, not per message. The spike ruled out both.