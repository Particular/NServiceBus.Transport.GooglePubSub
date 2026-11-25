# Move messages the receiver cannot read to the error queue

## Context

NServiceBus core expects a transport to remove a message that it cannot turn into a `MessageContext`. Core's [recoverability contract](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#messages-core-cannot-process) says the transport should move such a message to the error queue or to the queuing system's native dead-letter queue. It does not say which headers the moved message carries, or what to do when the move fails.

In this transport only one step runs before `MessageContext` exists and can fail for a particular message: `PubSubMessageMapper.FromPubsubMessage` reads the overflow headers described in [Message headers](../message-headers.md). It throws when the `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` attribute is not a decimal number, when the length exceeds the size of `Data`, or when the JSON at the start of `Data` is not a JSON object. Such a message comes from a sender that does not use this transport, or from a sender that wrote the overflow format incorrectly. Pub/Sub assigns every message an ID, so a missing message ID cannot occur. Two other steps also run before `MessageContext` exists, `RetryStateTracker.ApplyRetryHeaders` and `SubscriptionRetentionPolicy.ForMessage`, but neither reads anything from the message that `FromPubsubMessage` has not already validated: the first only replaces headers from this instance's in-memory retry state, and the second only looks up a retention duration already captured for the subscription. Neither is expected to throw.

`MessageProcessor.Process` does not catch that exception. `SubscriptionPump.ProcessMessage` logs it at `Error` and completes the message with an ack deadline of 0. Pub/Sub redelivers the message immediately, and the cycle repeats until subscription retention expires, which is 7 days with the subscription the installer creates. Each cycle logs an error and takes a concurrency slot.

Pub/Sub has an optional [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures) feature which this decision assumes will be [honoured](2026-11-18-dead-letter-topic.md) as proposed in [#56](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/56).

A failed dispatch to the error queue raises a critical error in the transport's other paths that move a message there. When core's move to the error queue fails inside `OnError`, `MessageProcessor` raises a critical error, as core's [recoverability contract](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#when-onerror-throws) requires. The satellite fallback described in [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md) does the same.

ServiceControl reads the error queue through this transport's receiver; see [Carry headers that exceed Pub/Sub attribute limits](2026-10-31-header-overflow.md). An unchanged copy keeps the attribute the receiver failed to read, so ServiceControl fails to read the copy in the same way. ServiceControl does not read Pub/Sub dead-letter topics.

## Decision

`MessageProcessor.Process` wraps the call to `FromPubsubMessage` in a try/catch, separate from the pipeline's. Only an exception from that call counts as unreadable: the receiver does not call `OnMessage` or `OnError`, and sends the message directly to the endpoint's error queue.

The copy is a regular message of this transport, sent through `GooglePubSubMessageDispatcher`:

- Headers are the original attributes, except:
  - `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` is renamed to `NServiceBus.Transport.GooglePubSub.UnreadableOverflowHeadersLength`, so the receiver does not try to read it again.
  - `NServiceBus.Transport.GooglePubSub.TimeToBeReceived` is removed, because the dispatcher reserves it and an error queue copy must not expire.
- `NServiceBus.FailedQ`, `NServiceBus.TimeOfFailure`, and the `NServiceBus.ExceptionInfo.*` headers are added from the mapping exception, as for a message that core moves to the error queue.
- The body is the original `Data`, unchanged.
- `NServiceBus.MessageId` is the attribute when present, otherwise the Pub/Sub message ID. The copy carries it as a header, because the dispatcher writes only headers and ServiceControl cannot ingest a failed message without it.

The dispatcher writes the copy in the overflow format when its headers do not fit as attributes, so the copy is readable by the receiver and by ServiceControl.

The receiver logs the move once at `Error`, with the native message ID, the subscription, and the exception.

When the move fails, the receiver raises a critical error with the message ``Failed to move message with native ID: `{nativeMessageId}` to the error queue`` and the dispatch exception. It then sets the message's ack deadline to 10 seconds rather than 0. The message returns, and the receiver tries the move again, without the immediate redelivery cycle described under Context.

When the acknowledgment fails after a successful move, the receiver records the message in the existing `messagesToBeAcknowledged` cache in `MessageProcessor`. The next delivery is acknowledged without being moved again.

## Consequences

- A configured dead-letter topic sees the message only if the move to the error queue keeps failing. A successful move acknowledges the message, so Pub/Sub never counts a delivery attempt for it and the dead-letter policy never applies. This is accepted, because publishing to the dead-letter topic would not change the message's unreadable status; it would still fail there. If the move keeps failing (see below) and the subscription has a dead-letter policy, Pub/Sub can still forward the still-unreadable message once `delivery_attempt` reaches `MaxDeliveryAttempts`, the same as for any other repeated release; see [Honor a dead-letter topic configured on a subscription](2026-11-18-dead-letter-topic.md). The forwarded message keeps the renamed attribute and none of the fault headers this decision adds, so it reaches the dead-letter topic without appearing in ServicePulse.
- An unreadable message reaches the error queue after one delivery, and stops taking concurrency slots and log volume.
- ServicePulse shows an error queue copy with its exception and failed queue. The body it shows is the raw `Data`, including the overflow JSON, which is the part needed to diagnose the sender.
- A retry from ServicePulse sends the copy back to the failed queue with the renamed attribute. The receiver reads it, but the body still starts with the overflow JSON, so the handler is likely to fail and recoverability moves the message to the error queue again. This is accepted: the fix belongs in the sender, and ServicePulse's edit and retry can correct the body.
- Moving to the error queue and acknowledging are not atomic. If the acknowledgment fails and the cache entry is evicted or another endpoint instance receives the redelivery, the error queue gets a duplicate.
- The error queue copy differs from the received message in one attribute name and the added fault headers. A consumer that reads the error topic without NServiceBus sees those differences.
- A move to the error queue that keeps failing, for example because the error queue topic is missing, raises a critical error for each attempt and delays the message by 10 seconds per attempt until subscription retention expires, a configured dead-letter policy forwards the message (see above), or the critical error action stops the endpoint. A missing error queue is reported the same way whether a handler failed or the receiver could not read the message. Each unreadable message raises its own critical error every 10 seconds. The `ConnectionCircuitBreaker` for StreamingPull reconnects (see [Receive via SubscriberServiceApiClient's StreamingPull](2026-10-20-streaming-pull.md)) only arms on connection failures in `PullMessages`; it does not see these per-message failures, and accepts not combining them, because the same failure already raises one uncombined critical error per failed message on the `OnError` path.
- `docs/message-headers.md` describes the overflow format and gains a section on unreadable overflow headers when this is implemented.

## Alternative approaches

### Copy the message unchanged to the error queue

This keeps the exact bytes the sender published. Rejected because ServiceControl reads the error queue through this transport's receiver, which would fail on the same attribute. The message would leave the endpoint's queue but would not appear in ServicePulse.

### Allow the message to be forwarded to dead-letter topic

The receiver could nack the message as it does today and rely on [Honor a dead-letter topic configured on a subscription](2026-11-18-dead-letter-topic.md) to move it to the error queue once `delivery_attempt` reaches `MaxDeliveryAttempts`. Rejected because it only applies to subscriptions that have a dead-letter policy; even with a policy configured, the message keeps taking a concurrency slot and logging an error on every immediate redelivery up to the limit, where moving it directly to the error queue stops both on the first delivery. Forwarding also bypasses core's error handling, so the message would reach the dead-letter topic without the fault headers this decision adds, unless combined with [Forward to the error queue's topic and convert the dead-letter attributes to fault headers](2026-11-18-dead-letter-topic.md#forward-to-the-error-queues-topic-and-convert-the-dead-letter-attributes-to-fault-headers), itself rejected there for its complexity.

### Publish to the dead-letter topic directly

The receiver could read `DeadLetterPolicy.DeadLetterTopic`, publish the message there, and acknowledge it, instead of waiting for Pub/Sub to forward it. This avoids up to `MaxDeliveryAttempts` redeliveries and does not depend on Pub/Sub's IAM roles. Rejected because the endpoint's own credentials would need publisher rights on the dead-letter topic, the transport would have to imitate the `CloudPubSubDeadLetterSource*` attributes, and a failed publish would need the same handling as a failed move to the error queue. [Honor a dead-letter topic configured on a subscription](2026-11-18-dead-letter-topic.md) rejects publishing to the dead-letter topic for the same reasons.

### Pass the failure to core recoverability through OnError

The receiver could build an `ErrorContext` from the attributes and `Data` and let core decide. This reuses core's error queue logic and any custom recoverability policy. Rejected because core's contract asks the transport to move such messages, `OnError` would be called without a preceding `OnMessage`, and the immediate and delayed retries that the default policy requests cannot succeed for a message whose headers cannot be read.
