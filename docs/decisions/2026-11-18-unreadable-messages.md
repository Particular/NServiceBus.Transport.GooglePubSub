# Move messages the receiver cannot read to the error queue

## Context

NServiceBus core expects a transport to remove a message that it cannot turn into a `MessageContext`. Core's [recoverability contract](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#messages-core-cannot-process) says the transport should move such a message to the error queue or to the queuing system's native dead-letter queue. It does not say which headers the moved message carries, or what to do when the move fails.

In this transport only one step runs before `MessageContext` exists and can fail for a particular message: `PubSubMessageMapper.FromPubsubMessage` reads the overflow headers described in [Message headers](../message-headers.md). It throws when the `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` attribute is not a decimal number, when the length exceeds the size of `Data`, or when the JSON at the start of `Data` is not a JSON object. Such a message comes from a sender that does not use this transport, or from a sender that wrote the overflow format incorrectly. Pub/Sub assigns every message an ID, so a missing message ID cannot occur.

`MessageProcessor.Process` does not catch that exception. `SubscriptionPump.ProcessMessage` logs it at `Error` and completes the message with an ack deadline of 0. Pub/Sub redelivers the message immediately, and the cycle repeats until subscription retention expires, which is 7 days with the subscription the installer creates. Each cycle logs an error and takes a concurrency slot. [Topology](../topology.md#provisioning-without-installers) tells users not to add a dead-letter topic, so Pub/Sub does not end the cycle either.

Other Particular transports handle the same case as follows. Each detects the failure before calling `OnMessage`.

| Transport | Destination | Message content | When the move fails | When completing the receive fails |
|---|---|---|---|---|
| RabbitMQ | Error queue, then ack | Body and properties unchanged | Requeues the message | Logs a warning; the error queue can get a duplicate |
| Amazon SQS | Error queue, then delete | Body and attributes unchanged | Sets visibility to 0 | Records the message ID and deletes the next delivery without processing it |
| Azure Service Bus | Native dead-letter queue | Unchanged | Not reviewed | Not reviewed |
| Azure Storage Queues | Error queue | Unchanged | Not reviewed | Not reviewed |
| SQL Server | Error queue, in the receive transaction | Unchanged | Rolls back the receive | Not applicable |

None of them adds `NServiceBus.FailedQ` or exception headers, so ServicePulse has no queue to return such a message to.

ServiceControl reads the error queue through this transport's receiver; see [Carry headers that exceed Pub/Sub attribute limits](2026-10-31-header-overflow.md). An unchanged copy keeps the attribute the receiver failed to read, so ServiceControl fails to read the copy in the same way.

Pub/Sub has a [dead-letter topic](https://cloud.google.com/pubsub/docs/handling-failures), configured per subscription with `DeadLetterPolicy`. The subscriber API has no call that dead-letters a given message. Pub/Sub forwards a message itself after `MaxDeliveryAttempts` delivery attempts, 5 to 100 with a default of 5. Google describes the count as approximate and forwarding as best effort. The count can reset to zero, especially for a pull subscription without active subscribers. Pub/Sub only counts attempts when its service account has publisher and subscriber roles for the dead-letter topic.

## Decision

When `FromPubsubMessage` throws, the receiver moves the message to the endpoint's error queue without calling `OnMessage` or `OnError`, and acknowledges it.

The copy is a regular message of this transport, sent through `GooglePubSubMessageDispatcher`:

- Headers are the original attributes, except:
  - `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` is renamed to `NServiceBus.Transport.GooglePubSub.UnreadableOverflowHeadersLength`, so the receiver does not try to read it again.
  - `NServiceBus.Transport.GooglePubSub.TimeToBeReceived` is removed, because the dispatcher reserves it and an error queue copy must not expire.
- `NServiceBus.FailedQ`, `NServiceBus.TimeOfFailure`, and the `NServiceBus.ExceptionInfo.*` headers are added from the mapping exception, as for a message that core moves to the error queue.
- The body is the original `Data`, unchanged.
- The message ID is the Pub/Sub message ID, or the `NServiceBus.MessageId` attribute when present.

The dispatcher writes the copy in the overflow format when its headers do not fit as attributes, so the copy is readable by the receiver and by ServiceControl.

The receiver logs the move once at `Error`, with the native message ID, the subscription, and the exception.

When the move fails, the receiver sets the message's ack deadline to 10 seconds rather than 0. The message returns, and the receiver tries the move again, without the immediate redelivery cycle described under Context.

When the acknowledgment fails after a successful move, the receiver records the message in the existing `messagesToBeAcknowledged` cache in `MessageProcessor`. The next delivery is acknowledged without being moved again.

The receiver does not use a dead-letter topic, whether or not the subscription has one.

## Consequences

- An unreadable message reaches the error queue after one delivery, and stops taking concurrency slots and log volume.
- ServicePulse shows the message with its exception and failed queue. The body it shows is the raw `Data`, including the overflow JSON, which is the part needed to diagnose the sender.
- A retry from ServicePulse sends the copy back to the failed queue with the renamed attribute. The receiver reads it, but the body still starts with the overflow JSON, so the handler is likely to fail and recoverability moves the message to the error queue again. This is accepted: the fix belongs in the sender, and ServicePulse's edit and retry can correct the body.
- Moving and acknowledging are not atomic. If the acknowledgment fails and the cache entry is evicted or another endpoint instance receives the redelivery, the error queue gets a duplicate. RabbitMQ and SQS accept the same risk.
- The copy differs from the received message in one attribute name and the added fault headers. A consumer that reads the error topic without NServiceBus sees those differences.
- A move that keeps failing, for example because the error queue topic is missing, delays the message by 10 seconds per attempt until subscription retention expires. The logged error identifies the cause.
- `docs/message-headers.md` describes the overflow format and gains a section on unreadable overflow headers when this is implemented.

## Alternative approaches

### Copy the message unchanged, as RabbitMQ and SQS do

This matches the other transports and keeps the exact bytes the sender published. Rejected because ServiceControl reads the error queue through this transport's receiver, which would fail on the same attribute. The message would leave the endpoint's queue but would not appear in ServicePulse.

### Let a configured dead-letter topic take the message

The receiver could keep nacking an unreadable message, and Pub/Sub would forward it after `MaxDeliveryAttempts`. This needs no code, and Pub/Sub adds the `CloudPubSubDeadLetterSource*` attributes that identify the source subscription. Rejected because it depends on a dead-letter topic that [Topology](../topology.md#provisioning-without-installers) tells users not to add: immediate and delayed retries count as delivery attempts, so Pub/Sub can take a message before recoverability finishes. Without a dead-letter topic the immediate redelivery cycle remains. ServiceControl does not read Pub/Sub dead-letter topics, so the message does not appear in ServicePulse.

### Publish to the subscription's dead-letter topic when one is configured

The receiver reads `Subscription` at startup to configure retention, so it could also read `DeadLetterPolicy.DeadLetterTopic` and publish the copy there, falling back to the error queue. This matches Azure Service Bus, which uses its native dead-letter queue. Rejected for now for the reasons above, and because the endpoint's own credentials would need publisher rights on the dead-letter topic, separate from the roles Pub/Sub's service account needs. Worth revisiting if the transport changes its guidance and supports a dead-letter topic as a safety net, for example with `MaxDeliveryAttempts` above the number of delivery attempts recoverability can use. The default policy of 5 immediate and 3 delayed retries uses up to 24 attempts, and because Google treats the count as approximate, such a bound cannot be exact.

### Pass the failure to core recoverability through OnError

The receiver could build an `ErrorContext` from the attributes and `Data` and let core decide. This reuses core's error queue logic and any custom recoverability policy. Rejected because core's contract asks the transport to move such messages, `OnError` would be called without a preceding `OnMessage`, and the immediate and delayed retries that the default policy requests cannot succeed for a message whose headers cannot be read.
