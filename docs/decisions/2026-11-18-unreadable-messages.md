# Move messages the receiver cannot read to the dead-letter topic or the error queue

## Context

NServiceBus core expects a transport to remove a message that it cannot turn into a `MessageContext`. Core's [recoverability contract](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#messages-core-cannot-process) says the transport should move such a message to the error queue or to the queuing system's native dead-letter queue. It does not say which headers the moved message carries, or what to do when the move fails.

In this transport only one step runs before `MessageContext` exists and can fail for a particular message: `PubSubMessageMapper.FromPubsubMessage` reads the overflow headers described in [Message headers](../message-headers.md). It throws when the `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` attribute is not a decimal number, when the length exceeds the size of `Data`, or when the JSON at the start of `Data` is not a JSON object. Such a message comes from a sender that does not use this transport, or from a sender that wrote the overflow format incorrectly. Pub/Sub assigns every message an ID, so a missing message ID cannot occur.

`MessageProcessor.Process` does not catch that exception. `SubscriptionPump.ProcessMessage` logs it at `Error` and completes the message with an ack deadline of 0. Pub/Sub redelivers the message immediately, and the cycle repeats until subscription retention expires, which is 7 days with the subscription the installer creates. Each cycle logs an error and takes a concurrency slot.

Pub/Sub has a [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures), configured per subscription with `DeadLetterPolicy`. The subscriber API has no call that dead-letters a given message. Pub/Sub forwards a message itself after `MaxDeliveryAttempts` delivery attempts, 5 to 100 with a default of 5, and adds the `CloudPubSubDeadLetterSource*` attributes that identify the source subscription. Google describes the count as approximate and forwarding as best effort. Pub/Sub forwards a message only when its service account has publisher and subscriber roles for the dead-letter topic. Without them, it still counts attempts but does not forward: in [measurements](../appendices/dead-letter-delivery-attempts.md), `delivery_attempt` rose above `MaxDeliveryAttempts` and the message kept returning. Each received message carries the count in `delivery_attempt`, which is 0 when the subscription has no dead-letter policy. [Topology](../topology.md#provisioning-without-installers) currently tells users not to add a dead-letter topic. [Honor a dead-letter topic configured on a subscription](2026-11-18-dead-letter-topic.md), proposed in [#56](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/56), changes that, and this decision assumes it.

RabbitMQ, Amazon SQS, Azure Storage Queues, and SQL Server detect the same case before calling `OnMessage` and move the message to the error queue unchanged. Azure Service Bus moves it to its native dead-letter queue. None of them adds `NServiceBus.FailedQ` or exception headers, so ServicePulse has no queue to return such a message to. When the move fails, RabbitMQ, Amazon SQS, Azure Service Bus, and Azure Storage Queues log the failure and let the message return. SQL Server rolls back the receive and reports the failure to a circuit breaker, which raises a critical error when failures continue for its wait time.

In this transport, a failed dispatch to the error queue raises a critical error in the other paths that move a message there. When core's move to the error queue fails inside `OnError`, `MessageProcessor` raises a critical error, as core's [recoverability contract](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#when-onerror-throws) requires. The satellite fallback described in [Delay retries by setting the ack deadline](2026-10-15-delayed-retries-ack-deadline.md) does the same.

ServiceControl reads the error queue through this transport's receiver; see [Carry headers that exceed Pub/Sub attribute limits](2026-10-31-header-overflow.md). An unchanged copy keeps the attribute the receiver failed to read, so ServiceControl fails to read the copy in the same way. ServiceControl does not read Pub/Sub dead-letter topics.

## Decision

When `FromPubsubMessage` throws, the receiver does not call `OnMessage` or `OnError`. It sends the message to the subscription's dead-letter topic when the subscription has one, and to the endpoint's error queue otherwise.

### Subscription with a dead-letter policy

The receiver reads `DeadLetterPolicy` when it reads the subscription before starting its pump, as described in [Honor a dead-letter topic configured on a subscription](2026-11-18-dead-letter-topic.md).

- The receiver nacks the message with an ack deadline of 0, so Pub/Sub forwards it after `MaxDeliveryAttempts` delivery attempts. The transport does not publish to the dead-letter topic itself.
- The receiver logs each attempt at `Warning`, with the native message ID, the subscription, `delivery_attempt`, and the exception. It logs at `Error` when `delivery_attempt` reaches `MaxDeliveryAttempts`, which is the attempt after which Pub/Sub forwards the message.
- When `delivery_attempt` is greater than `MaxDeliveryAttempts`, Pub/Sub did not forward the message after its last attempt, which points to missing roles for its service account. The receiver logs a warning that names the subscription and the roles, and moves the message to the error queue as described below.

### Subscription without a dead-letter policy

The receiver moves the message to the endpoint's error queue and acknowledges it.

The copy is a regular message of this transport, sent through `GooglePubSubMessageDispatcher`:

- Headers are the original attributes, except:
  - `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` is renamed to `NServiceBus.Transport.GooglePubSub.UnreadableOverflowHeadersLength`, so the receiver does not try to read it again.
  - `NServiceBus.Transport.GooglePubSub.TimeToBeReceived` is removed, because the dispatcher reserves it and an error queue copy must not expire.
- `NServiceBus.FailedQ`, `NServiceBus.TimeOfFailure`, and the `NServiceBus.ExceptionInfo.*` headers are added from the mapping exception, as for a message that core moves to the error queue.
- The body is the original `Data`, unchanged.
- The message ID is the Pub/Sub message ID, or the `NServiceBus.MessageId` attribute when present.

The dispatcher writes the copy in the overflow format when its headers do not fit as attributes, so the copy is readable by the receiver and by ServiceControl.

The receiver logs the move once at `Error`, with the native message ID, the subscription, and the exception.

When the move fails, the receiver raises a critical error with the message ``Failed to move message with native ID: `{nativeMessageId}` to the error queue`` and the dispatch exception. It then sets the message's ack deadline to 10 seconds rather than 0. The message returns, and the receiver tries the move again, without the immediate redelivery cycle described under Context.

When the acknowledgment fails after a successful move, the receiver records the message in the existing `messagesToBeAcknowledged` cache in `MessageProcessor`. The next delivery is acknowledged without being moved again.

## Consequences

- A user who configures a dead-letter topic finds unreadable messages in it, next to any other message Pub/Sub could not deliver. The message is the one the sender published, with the `CloudPubSubDeadLetterSource*` attributes added, so it keeps the attribute the receiver could not read.
- Messages in the dead-letter topic do not appear in ServicePulse. Users must attach a subscription to the dead-letter topic and monitor it; Pub/Sub loses messages published to a topic without subscriptions. [Honor a dead-letter topic configured on a subscription](2026-11-18-dead-letter-topic.md) has the same consequence for the topology documentation.
- With a dead-letter policy, an unreadable message is redelivered immediately up to `MaxDeliveryAttempts` times, at most 100, before Pub/Sub forwards it. Each attempt takes a concurrency slot and logs a warning. Because Google treats the count as approximate, the number of attempts can differ from `MaxDeliveryAttempts`.
- The endpoint needs no permission on the dead-letter topic. Pub/Sub's service account needs the roles Google lists, which deployment grants.
- The fallback to the error queue relies on `delivery_attempt` exceeding `MaxDeliveryAttempts` when Pub/Sub's service account lacks the roles, as the [measurements](../appendices/dead-letter-delivery-attempts.md) against Google Cloud show. The message is redelivered `MaxDeliveryAttempts` times before the fallback applies. The measurements used unary `Pull` with one subscriber, and the count dropped back once, which delays the fallback by the attempts lost.
- Without a dead-letter policy, an unreadable message reaches the error queue after one delivery, and stops taking concurrency slots and log volume.
- ServicePulse shows an error queue copy with its exception and failed queue. The body it shows is the raw `Data`, including the overflow JSON, which is the part needed to diagnose the sender.
- A retry from ServicePulse sends the copy back to the failed queue with the renamed attribute. The receiver reads it, but the body still starts with the overflow JSON, so the handler is likely to fail and recoverability moves the message to the error queue again. This is accepted: the fix belongs in the sender, and ServicePulse's edit and retry can correct the body.
- Moving to the error queue and acknowledging are not atomic. If the acknowledgment fails and the cache entry is evicted or another endpoint instance receives the redelivery, the error queue gets a duplicate. RabbitMQ and SQS accept the same risk. Forwarding to the dead-letter topic is done by Pub/Sub and has no such step in the transport.
- The error queue copy differs from the received message in one attribute name and the added fault headers. A consumer that reads the error topic without NServiceBus sees those differences.
- A move to the error queue that keeps failing, for example because the error queue topic is missing, raises a critical error for each attempt and delays the message by 10 seconds per attempt until subscription retention expires or the critical error action stops the endpoint. A missing error queue is reported the same way whether a handler failed or the receiver could not read the message. Each unreadable message raises its own critical error every 10 seconds; the transport has no circuit breaker to combine them, and accepts this, because the same failure already raises one critical error per failed message on the `OnError` path.
- `docs/message-headers.md` describes the overflow format and gains a section on unreadable overflow headers when this is implemented.

## Alternative approaches

### Always move to the error queue

The receiver would ignore a configured dead-letter topic and always use the error queue. Every unreadable message would then appear in ServicePulse, and the transport would not depend on Pub/Sub's IAM roles or on how Pub/Sub counts `delivery_attempt`. Rejected because a dead-letter topic is the user's configured destination for messages that subscribers cannot process. Core's contract allows either destination, and Azure Service Bus uses its native dead-letter queue for the same case.

### Copy the message unchanged to the error queue, as RabbitMQ and SQS do

This matches the other transports and keeps the exact bytes the sender published. Rejected because ServiceControl reads the error queue through this transport's receiver, which would fail on the same attribute. The message would leave the endpoint's queue but would not appear in ServicePulse.

### Publish to the dead-letter topic directly

The receiver could read `DeadLetterPolicy.DeadLetterTopic`, publish the message there, and acknowledge it, instead of waiting for Pub/Sub to forward it. This avoids up to `MaxDeliveryAttempts` redeliveries and does not depend on Pub/Sub's IAM roles. Rejected because the endpoint's own credentials would need publisher rights on the dead-letter topic, the transport would have to imitate the `CloudPubSubDeadLetterSource*` attributes, and a failed publish would need the same handling as a failed move to the error queue. [Honor a dead-letter topic configured on a subscription](2026-11-18-dead-letter-topic.md) rejects publishing to the dead-letter topic for the same reasons.

### Pass the failure to core recoverability through OnError

The receiver could build an `ErrorContext` from the attributes and `Data` and let core decide. This reuses core's error queue logic and any custom recoverability policy. Rejected because core's contract asks the transport to move such messages, `OnError` would be called without a preceding `OnMessage`, and the immediate and delayed retries that the default policy requests cannot succeed for a message whose headers cannot be read.
