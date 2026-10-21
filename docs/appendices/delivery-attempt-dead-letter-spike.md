# Spike: retry counts from Pub/Sub `delivery_attempt`

This spike tested whether Pub/Sub's `delivery_attempt` can replace the in-memory retry state that [delayed retries](../decisions/2026-10-15-delayed-retries-ack-deadline.md) keep per endpoint instance. It also measured what a dead-letter policy adds to infrastructure setup. The spike recommends a direction and contains no production code.

## Recommendation

Do not derive retry counts from `delivery_attempt`, in any of the designs evaluated here. Publish a retry copy for each delayed retry, so that `NServiceBus.Retries` and the other retry headers travel with the message. Keep the in-memory count for immediate retries, which the [recoverability contract](https://github.com/Particular/NServiceBus/blob/docs/recoverability-transport-contract/docs/recoverability.md#counting-failures) allows.

The reasons, each covered in detail below:

- The current design is measurably off on a scaled-out endpoint. With two instances and the default policy, messages got 25 to 40 deliveries instead of 24, and the delayed retry count went backwards for all 10 messages tested.
- `delivery_attempt` follows every delivery across instances while nothing unusual happens. Under load with stream reconnects, though, values repeated, skipped by up to 6, and dropped back to 1. It also counts deliveries that did not fail.
- Deriving the delayed retry count requires a fixed number of immediate retries per round. That holds for the default policy only, not for custom or satellite policies. Several headers on the retry copy cannot be reconstructed from a number.
- A dead-letter policy adds one topic, one subscription, and three IAM bindings per endpoint with one event subscription. Installers would need `setIamPolicy`. Adding a policy to an existing subscription took effect after anything from seconds to more than 15 minutes.
- A retry copy puts back the cost that no-copy retries saved. For a delayed retry, the incremental throughput goes from `B` to about `3B`, because the copy is published, delivered early, and held until it is due (inferred, see [comparison](#5-compare-the-designs)). At the measured list price, that is $0.11 instead of $0.04 per million retries of 1 KiB messages. The cost applies only to failing messages.

The recommendation would change under these conditions:

- If per-instance drift is acceptable and documented, keep the current design. It needs no extra infrastructure.
- If Google documents `delivery_attempt` as exact, or the reconnect anomalies stop appearing in a repeat of the load test, the [hybrid](#4-hybrid-design) becomes viable for the default policy. Users would then have to accept the dead-letter infrastructure.
- If a separate spike of the copy-and-hold mechanism finds problems that the delayed retry decision does not already accept, keep the current design. Such problems include duplicates after a crash between publish and acknowledge, or the extra delivery's latency.

A separate problem showed up during the endpoint runs and affects every design. Moving a message to the error queue fails when a fault header exceeds Pub/Sub's 1,024-byte attribute limit. The stack trace header in the test was 2,602 bytes. The recoverability policy then raises a critical error and nacks, so the message keeps retrying until retention expires. [Spike #9](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/9) predicted this. No issue tracks it yet.

## Method

The experiments ran against a real Google Cloud project on October 21, 2026, with .NET SDK 10.0.401, `Google.Cloud.PubSub.V1` 3.39.0, and NServiceBus 10.2.9. They also ran against the Pub/Sub emulator in `gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators`, Google Cloud SDK 589.0.0.

- [`spike/DeliveryAttempt`](../../spike/DeliveryAttempt) is a console app. Its `StreamReceiver` sends the same initial `StreamingPullRequest` as `SubscriptionPump`: the subscription, `StreamAckDeadlineSeconds`, a `ClientId` that stays the same across reconnects, and `MaxOutstandingMessages`. It completes messages with the unary `Acknowledge` and `ModifyAckDeadline` RPCs. Each experiment is a command. Raw output is in [`spike/DeliveryAttempt/measurements`](../../spike/DeliveryAttempt/measurements).
- [`spike/DeliveryAttempt.Endpoint`](../../spike/DeliveryAttempt.Endpoint) runs a real endpoint with this transport. Its handler always fails, and its policy logs the counts core sees for each failure. A measurement-only log line in `SubscriptionPump` records `delivery_attempt` for each delivery. That change is not a proposed implementation.
- Every resource name started with `spike-da-`. The [cleanup section](#cleanup) lists what was deleted.

Each answer carries one or more of these labels. Measured means an experiment in this spike produced the result. Documented means Google's documentation or the NServiceBus source states it. Inferred means it follows from the measured and documented facts but was not tested directly.

## Emulator support

Evidence: measured and documented.

The emulator supports dead-letter policies, `delivery_attempt`, and forwarding. Its documentation lists "Forwarding messages to dead-letter topics" as supported and "IAM operations are not supported" as a [known limitation](https://cloud.google.com/pubsub/docs/emulator#known_limitations). The emulator differs from the real service in ways that matter for this spike:

| Behavior | Real service | Emulator |
|---|---|---|
| Expiry of a deadline set by `ModifyAckDeadline` | Counted | Counted |
| Expiry while only the stream's ack deadline applies | Not redelivered on the open stream; the service ends the stream and redelivers without counting | Redelivered on the open stream after the deadline, counted |
| Expiry after the stream closed | Not counted | Counted |
| Forwarding without the service agent's roles | Never forwarded | Forwarded at the limit |
| IAM calls | Required | Rejected with `Unimplemented` |
| Invalid `max_delivery_attempts` | `InvalidArgument` | `OutOfRange` |

The emulator can check that code reads the field. It cannot show how the real service counts.

## Questions about `delivery_attempt`

### 1. Which events increment it

Evidence: measured, single subscriber, `max_delivery_attempts = 100`. Results are in `events-real.txt`, `expiry-real.txt`, and `expiry-open-stream-real.txt`.

| Event | Effect on the next delivery's `delivery_attempt` |
|---|---|
| Nack, `ModifyAckDeadline` 0 s | +1. Four nacks gave 1, 2, 3, 4, 5, each redelivered about 0.5 s later. |
| Delayed retry, `ModifyAckDeadline` 5 s | +1. Three delays gave 1, 2, 3, 4, redelivered 6.0 to 6.6 s later. |
| Lease renewal before expiry | No change. Four renewals of 15 s did not count. |
| Expiry of a deadline set by `ModifyAckDeadline`, stream open | +1. A 15 s deadline redelivered after 16.0 and 16.6 s; a 60 s deadline, the pump's renewal, after 61.0 and 61.4 s. |
| Expiry while only the stream's ack deadline applies, stream open | Not redelivered on that stream. The service ended the stream with `Unavailable` 75 to 123 s after publish. The message came back on the next stream with the same value. |
| Stream canceled without completion, then reopened | No change. Messages came back after the stream's deadline (61.4 s for 60 s, 10.5 and 11.0 s for 10 s) with the same value. |
| `ModifyAckDeadline` 15 s, then stream closed and reopened after 30 s | Repeat, then skip: 1, 1, 3. |
| Nacks sent during `Stop` or `ChangeConcurrency`, after the stream is canceled | +1. Five of five went from 1 to 2 on a new pump. Under load, 47 of 47 and 8 of 8 went up by 1. |
| Stream closed and reopened three times while the lease was renewed | No change, and no redelivery. The following nack gave 2. |
| Failed `Acknowledge` before the first renewal | The stream-deadline case above. A failure after a renewal is the `ModifyAckDeadline` expiry case. |
| Unary `Pull`, subscription deadline 10 s, no completion | +1 per expiry: 1, 2, 3. |

[Google's definition](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1#receivedmessage) is "1 + (number of NACKs) + (number of ack_deadline exceeds) for this message". The real service follows it for nacks, delays, and expiries while the stream stays open. It does not count an expiry when the stream that held the message has ended.

For this transport's pump, the effects are as follows (inferred from the table and `SubscriptionPump`):

- Immediate retries, delayed retries, and shutdown nacks each count once.
- The pump renews a lease at the first 5-second tick after receipt. Most expiries therefore have a deadline set by `ModifyAckDeadline` and count. Examples are reaching `MaxAutoLeaseRenewalDuration` and an `Acknowledge` failure after a renewal.
- A crash, or a failed `Acknowledge` before the first renewal, produces a redelivery that may not count.
- The test's "Acknowledge with a stale ack ID" case could not be observed on the real service, because the open stream never redelivered the message. On the emulator, the stale acknowledgment did not remove the message.

### 2. Consistency across processes

Evidence: measured. Results are in `load1-analysis.txt` and `load2-analysis.txt`.

Separate worker processes received from one subscription with `max_delivery_attempts = 100`. Each worker ran 8 concurrent slots with `MaxOutstandingMessages = 50`, a 10-second stream deadline, and the pump's stop behavior. Every message was completed until its reported `delivery_attempt` reached 6, then acknowledged. Each worker reconnected its stream every 25 seconds and restarted its pump every 60 seconds. That is far more often than the transport does, which reconnects on Google's periodic close, `Stop`, and `ChangeConcurrency`. One worker per run was killed with `SIGKILL`.

Run 1 had 800 messages and 4 workers, with one started after the kill, for 7,035 deliveries. Run 2 had 2,000 messages and 4 workers, for 12,037 deliveries.

| Completion of the previous delivery | Pairs | +1 | Repeated | Skipped | Decreased |
|---|---:|---:|---:|---:|---:|
| Run 1, nack | 1,604 | 1,570 | 18 | 16 | 0 |
| Run 1, delay 2 s | 1,392 | 1,389 | 1 | 2 | 0 |
| Run 1, shutdown nack | 8 | 8 | 0 | 0 | 0 |
| Run 1, left to expire on the stream deadline | 3,231 | 0 | 3,231 | 0 | 0 |
| Run 2, nack | 5,397 | 5,039 | 136 | 187 | 35 |
| Run 2, delay 2 s | 4,593 | 4,297 | 65 | 135 | 96 |
| Run 2, shutdown nack | 47 | 47 | 0 | 0 | 0 |

- In both runs, every first delivery reported 1. No message was delivered after it was acknowledged, and no delivery overlapped the previous delivery of the same message.
- Values repeated, skipped, and decreased. Skips were 2 to 6. All 131 decreases in run 2 reported 1 and happened within 1.5 seconds. They belonged to messages last completed on a worker's first stream, 8 to 15 seconds after publish, just before all four workers reconnected. The messages came back about 22 seconds later reporting 1, and the following delivery reported the true count. In both runs, a repeat or decrease was usually followed by a skip that restored the count.
- In run 1, messages left to expire were redelivered about every 28 seconds, after the forced reconnects, and the value never increased. That matches the stream-deadline case in question 1.
- In run 2, the reported value equaled the observed delivery number for 11,641 of 12,037 deliveries. It was lower for the rest, by 1 to 6.

### 3. Exact, approximate, or best effort

Evidence: documented and measured.

Google documents the value as approximate:

- [`ReceivedMessage.delivery_attempt`](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1#receivedmessage): "The approximate number of times that Pub/Sub has attempted to deliver the associated message to a subscriber." And: "The value is calculated at best effort and is approximate."
- [`DeadLetterPolicy.max_delivery_attempts`](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1#deadletterpolicy): "This field will be honored on a best effort basis."
- [Dead-letter topics](https://cloud.google.com/pubsub/docs/handling-failures): "The tracked number of delivery attempts for a message may also reset to zero, especially for a pull subscription with inactive subscribers." The same page states that Pub/Sub "only counts delivery attempts when a dead-letter topic is configured correctly and includes the correct IAM permissions."

The measurements agree that the value is approximate. With a single subscriber and no stream changes, it was exact. Under reconnects it repeated, skipped, and dropped to 1. Without the service agent's roles it still counted 1 to 10, which contradicts the second documentation quote.

### 4. Limits of `max_delivery_attempts`

Evidence: measured and documented. Results are in `limits-real.txt` and `e2e-one-instance.txt`.

- Unset and 0 read back as 5, the documented default. Pub/Sub accepted 5 and 100 and rejected 4 and 101 with `InvalidArgument`. Google documents a range of 5 to 100.
- At the limit of 5, a message nacked five times was forwarded 0.5 to 0.7 seconds after the fifth nack. A message delayed with `ModifyAckDeadline` 5 s was forwarded 6.2 to 6.3 seconds after its fifth delivery, when the deadline expired. Pub/Sub never delivered a sixth time.
- The forwarded message had a new message ID and the original attributes. It also carried `CloudPubSubDeadLetterSourceDeliveryCount = 5`, `CloudPubSubDeadLetterSourceSubscription`, `CloudPubSubDeadLetterSourceSubscriptionProject`, and `CloudPubSubDeadLetterSourceTopicPublishTime`.
- When the limit is reached while NServiceBus still wants to retry, the message leaves the subscription without fault headers. The endpoint never sees it again (measured). ServiceControl cannot ingest it, see [infrastructure question 4](#4-the-error-queue-as-the-dead-letter-topic).

A policy with `I` immediate retries and `D` delayed retries needs `(I + 1) × (D + 1)` deliveries. The endpoint run measured 24 for NServiceBus 10's default of 5 immediate retries and 3 delayed retries. So a limit of 100 leaves the default policy 76 deliveries of margin, for deliveries that count without failing and for skips (inferred). A policy with 10 immediate and 10 delayed retries needs 121 and cannot fit. A policy needing more than 100 deliveries is dead-lettered before NServiceBus moves the message to the error queue. Google also states that Pub/Sub "might forward a message after fewer attempts than configured" (documented).

### 5. Retention and dead-lettering

Evidence: measured. Results are in `retention-real.txt`.

Four subscriptions on one topic shared one dead-letter topic, each with 10-minute retention and `max_delivery_attempts = 5`. At an age of 13.7 minutes, three messages had expired and been dropped without forwarding:

- one that was never pulled
- one that was nacked twice and then left alone
- one whose lease was renewed every 20 seconds up to an age of 12.1 minutes, without renewal errors

The control message, nacked five times, was forwarded. This agrees with spike #9. Dead-lettering is no safety net for retention expiry.

### 6. The field in `Google.Cloud.PubSub.V1` 3.39.0

Evidence: measured.

`ReceivedMessage.DeliveryAttempt` on the `StreamingPull` response carries the value: 1, 2, 3, and so on with a dead-letter policy, and 0 without one. The raw message has no `googclient_deliveryattempt` attribute. The [documentation's note](https://cloud.google.com/pubsub/docs/handling-failures#track-delivery-attempts) about that attribute most likely refers to the high-level `SubscriberClient`, which the transport does not use (inferred).

## Questions about mapping to NServiceBus

### 1. `ImmediateProcessingFailures` from `delivery_attempt`

Evidence: measured for the default policy, inferred for the rest.

On one instance with the default policy, core's `ImmediateProcessingFailures` was `((a − 1) mod 6) + 1` for every delivery, where `a` is `delivery_attempt` (`e2e-one-instance.txt`). The transport has no direct way to compute that, for these reasons (inferred):

- No-copy retries keep the same message, so `delivery_attempt` keeps counting across delayed retries. The transport can use it as `ImmediateProcessingFailures` only if it knows where the current round started. That position is the per-instance state the spike set out to remove.
- Using `delivery_attempt` directly, as the SQS transport does, gives every delivery after the first delayed retry a count above the immediate retry limit. `DefaultRecoverabilityPolicy` would then request a delayed retry on every later failure. The default policy would make 9 deliveries instead of 24. SQS avoids this because each delayed retry there is a new message.
- The modulo form needs the configured number of immediate retries. The transport is not given it. It could read core's undocumented setting key, as the startup check does for delayed retries.

Deliveries that did not fail also count. Measured examples are shutdown nacks, expiries after a renewal, and failed acknowledgments after a renewal. The contract accepts that: "If it also counts deliveries that did not fail, such as a redelivery after a lease expired, the message gets fewer immediate retries." Skips have the same effect. Repeats and decreases give more retries, which the contract accepts for in-memory counts. Each deviation is within what the contract allows. The derivation itself is the problem, as listed above.

### 2. The delayed retry count from `delivery_attempt`

Evidence: measured for the default policy, inferred for the rest.

`(a − 1) div (I + 1)` matched core's `DelayedDeliveriesPerformed` for all 72 deliveries in the single-instance run. It holds only when every round has exactly `I + 1` deliveries:

- The default policy has fixed rounds. A delivery that counts without failing shifts every later round by one. The derived count can then reach the next delayed retry one failure early, and the policy skips a delayed retry it should have made.
- A custom policy can return `DelayedRetry` after any number of failures, for example by exception type. The round length is unknown, and the derivation fails.
- A satellite policy, such as the Gateway's, is a separate function that core passes to the satellite executor. The transport does not know its immediate retry count, and the derivation fails.

### 3. Headers that cannot be reconstructed

Evidence: documented from core's source, inferred effects.

`DelayedRetry.GetRoutingContexts` copies `IRecoverabilityActionContext.Headers` to the retry copy. It then sets `NServiceBus.Retries` and `NServiceBus.Retries.Timestamp`. It also sets `NServiceBus.OpenTelemetry.StartNewTrace` when `PopulateRecoverabilityTraceMetadataBehavior` found a `traceparent` header.

| Header or change | Reconstructible from `delivery_attempt` | Effect when missing |
|---|---|---|
| `NServiceBus.Retries` | Only under the conditions in question 2 | `DelayedDeliveriesPerformed` restarts, so the policy repeats delayed retries, uses shorter delays, and numbers notifications and metrics from 1 again. |
| `NServiceBus.Retries.Timestamp` | No. Neither a count nor the publish time gives the time of the last delayed retry. | `DefaultRecoverabilityPolicy.HasReachedMaxTime` never stops retries. With delays of at most 600 seconds, that matters only after an outage of more than a day. Retention still bounds retries. |
| `NServiceBus.OpenTelemetry.StartNewTrace` | Yes, by repeating core's rule. The rule is internal to core. | `ActivityFactory` continues the original trace for the retry instead of starting a new one. |
| Headers that a user's recoverability behavior or custom action adds, changes, or removes | No | The changes are lost on an instance without the snapshot. |

### 4. Hybrid design

Evidence: measured inputs, inferred design.

In the hybrid, the snapshot stays as a cache. On each delivery, the transport takes the larger of the cached counts and the counts derived from `delivery_attempt`. It writes the result into the received headers.

- It removes the restart and the backwards count for the default policy, as long as `delivery_attempt` is accurate. In the two-instance run, `delivery_attempt` equaled the delivery number on both instances, while the current design restarted counts.
- It cannot help when `delivery_attempt` is 0. That happens without a dead-letter policy, for minutes after one is added, and on a stream opened before the policy took effect. In those cases it falls back to the current behavior.
- A reported drop to 1 is harmless on an instance with cached state. On an instance without state, it restarts the counts, as today. Run 2 had 131 such deliveries out of 12,037, in one burst.
- Skips and deliveries that did not fail make the derived counts too high, so a message can skip immediate retries or a whole delayed retry. The contract does not describe fewer delayed retries than configured.
- On an instance without the snapshot, `NServiceBus.Retries.Timestamp` and user header changes are missing, and the transport would have to invent the timestamp.
- Custom and satellite policies get no benefit. The transport would need to detect them and fall back.
- Every receiving subscription would need a dead-letter policy, with the infrastructure listed below.

A simpler variant uses `delivery_attempt` only as a ceiling. It moves a message to the error queue once the value exceeds the policy's total of `(I + 1) × (D + 1)` deliveries. That bounds total deliveries across instances but leaves the per-round counts and headers as they are today. It needs the same infrastructure and the same policy assumptions.

### 5. Compare the designs

Evidence: measured where cited, otherwise inferred.

| Design | Counts across instances | Headers on retries | Infrastructure | Cost per delayed retry |
|---|---|---|---|---|
| Current: in-memory counts and header snapshot | Restart and go backwards. Two instances: 25 to 40 deliveries for a budget of 24, backwards in 10 of 10 messages (measured). | Correct on the instance that holds the snapshot, original headers elsewhere | Subscription only | `B` delivered |
| Derive both counts from `delivery_attempt` | Correct with the default policy and no anomalies; wrong for custom and satellite policies | Retry count only; timestamp and user changes lost | Dead-letter policy | `B` |
| SQS-style maximum of in-memory count and `delivery_attempt` | No immediate retries after the first delayed retry | As today | Dead-letter policy | `B` |
| Hybrid lower bound | Restart and backwards removed for the default policy when the value is accurate; errors listed in question 4 | Lost on instances without the snapshot | Dead-letter policy | `B` |
| Ceiling only | Total bounded; per-round counts as today | As today | Dead-letter policy | `B` |
| Publish a retry copy | Delayed count exact, because it travels in the header; immediate count in memory, as the contract allows | All headers travel with the copy | Subscription only | About `3B`: the copy published, delivered early, held, and delivered again |

The [cost appendix](delayed-retry-costs.md) modeled a copy as `2B`, a publish and one delivery. Pub/Sub cannot delay a published message, so the copy must be received and held with `ModifyAckDeadline` until it is due. That adds one delivery, a cost not in the appendix. At $40 per TiB, a 1 MiB message costs about $114 per million copy retries instead of $38. The appendix also measured higher allocations for the copy path. The copy-and-hold mechanism has not been spiked. A copy published before the original is acknowledged can produce a duplicate after a crash, which `ReceiveOnly` already permits.

A copy also removes the satellite dispatcher interception. Core would dispatch the copy normally, so the transport would no longer subclass `DelayedRetry` or rely on its side effects (inferred).

## Questions about infrastructure

### 1. Resources and bindings for a dead-letter policy

Evidence: measured and documented.

For one input subscription and one event subscription:

- A dead-letter topic. One per endpoint is enough. In the retention experiment, four subscriptions shared one dead-letter topic, and each forwarded message named its source in `CloudPubSubDeadLetterSourceSubscription` (measured). One per subscription doubles the resources. One topic shared across endpoints needs only one publisher binding but mixes every endpoint's dead letters.
- A subscription on the dead-letter topic. Without one, Pub/Sub drops forwarded messages: "messages published to a topic with no subscriptions are lost" ([`DeadLetterPolicy`](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1#deadletterpolicy)).
- `roles/pubsub.publisher` for the Pub/Sub service agent on the dead-letter topic, and `roles/pubsub.subscriber` on each source subscription. Without them nothing was forwarded (measured). The service agent's project-level `roles/pubsub.serviceAgent` was not enough.
- A dead-letter policy on each source subscription, with `max_delivery_attempts` set. The error queue subscription needs none.

The service agent is `service-PROJECT_NUMBER@gcp-sa-pubsub.iam.gserviceaccount.com` ([documented](https://cloud.google.com/pubsub/docs/handling-failures#grant_forwarding_permissions)). The transport knows the project ID, not the number. Two lookups worked (measured):

- Resource Manager `projects.get` returns `projectNumber`. It needs `resourcemanager.projects.get`, which `roles/pubsub.viewer`, `roles/pubsub.editor`, and `roles/pubsub.admin` include. It adds a Resource Manager client dependency.
- Service Usage `generateServiceIdentity` for `pubsub.googleapis.com` returns the email. It needs `serviceusage.services.generateServiceIdentity`.

A setting for the project number would avoid the lookup.

### 2. Permissions

Evidence: role contents measured with `gcloud iam roles describe`; the required permissions are inferred from the API calls each identity makes.

| Identity | Today | With a dead-letter policy |
|---|---|---|
| Installer | `pubsub.topics.create`, `pubsub.subscriptions.create`, `pubsub.topics.attachSubscription`; all in `roles/pubsub.editor` | Also `pubsub.topics.getIamPolicy`, `pubsub.topics.setIamPolicy`, `pubsub.subscriptions.getIamPolicy`, and `pubsub.subscriptions.setIamPolicy`, which are in `roles/pubsub.admin` but not `roles/pubsub.editor`. Also `pubsub.subscriptions.update` to change existing subscriptions, and the project number lookup permission. |
| Runtime | `pubsub.subscriptions.consume`, `pubsub.topics.publish`, `pubsub.subscriptions.get` | Unchanged. `delivery_attempt` arrives on the pull response. |
| Pub/Sub service agent | Nothing beyond its default role | Publisher on the dead-letter topic, subscriber on each source subscription |

### 3. Updating existing subscriptions

Evidence: measured. Results are in the `update-*.txt` files.

Adding a policy takes an `UpdateSubscription` call with the field mask `dead_letter_policy`, plus the IAM grants. Both the API and `gcloud pubsub subscriptions update` worked. When the policy took effect varied:

- On a subscription with no messages yet, it took effect immediately: 1 to 5, then forwarded.
- On subscriptions with earlier activity, counting started within seconds in two runs.
- In six other runs, `delivery_attempt` stayed 0 for the whole observation, which lasted from under a minute to 15 minutes. Those runs kept a stream open through the update, reopened it right after, reopened it after 30 seconds with no stream connected, or connected only after the update.
- Five of those subscriptions were checked again later, and all of them counted. Two still reported 0 about 90 seconds after the update and counted within six minutes. One had reported 0 for 15 minutes on a stream opened right after the update, and counted about 30 minutes after the update.
- Messages already in the subscription started again at 1. Earlier nacks were not counted.

Risks of updating subscriptions automatically (inferred from these results):

- The policy takes effect at an unpredictable time, and a running endpoint may not see it until its streams reconnect. Code that relies on the value must treat 0 as unknown.
- An installer would overwrite a dead-letter policy that the operator configured, including its topic and limit.
- IAM changes are read-modify-write operations on each resource's policy. Every endpoint instance runs the installer, so instances could race and fail with concurrency errors, or overwrite bindings made by others.
- Organization policies or least-privilege setups may forbid an application identity from changing IAM. The installer would then fail where it succeeds today.
- Removing a policy, or a change to `max_delivery_attempts` below the policy's budget, changes behavior for messages already retrying.

### 4. The error queue as the dead-letter topic

Evidence: measured attributes, documented ServiceControl behavior from its source.

Pub/Sub accepts any topic as a dead-letter topic, including the source topic itself (measured). A message forwarded to the error queue topic has the original attributes, a new message ID, and the `CloudPubSubDeadLetterSource*` attributes. It lacks the headers that core's `MoveToError` adds: `NServiceBus.FailedQ`, `NServiceBus.TimeOfFailure`, the `NServiceBus.ExceptionInfo.*` headers, and the processing endpoint and host headers. It also lacks `NServiceBus.Retries`, because no-copy retries never change the published attributes.

ServiceControl's `FailedMessageFactory.ParseFailureDetails` throws "Missing 'NServiceBus.FailedQ' header. Message is poison message or incorrectly send to (error) queue." After three attempts, `ErrorIngestionFaultPolicy` stores the message as a failed import. The "Error Message Ingestion" custom check then fails. The message does not appear in ServicePulse as a failed message, and reimporting it would hit the same missing header (inferred). The error queue topic would also need the publisher binding.

### 5. Setup without installers

Evidence: measured. These commands ran against the test project with prefixed names; the names below are examples.

For an endpoint `sales` that subscribes to `events.Contracts.OrderPlaced`, with error queue `error`. Today:

```shell
PROJECT=my-project
gcloud pubsub topics create sales error events.Contracts.OrderPlaced --project=$PROJECT
for SUB in sales error; do
  gcloud pubsub subscriptions create $SUB --topic=$SUB --ack-deadline=30 \
    --message-retention-duration=7d --expiration-period=never --project=$PROJECT
done
gcloud pubsub subscriptions create sales-events.Contracts.OrderPlaced --topic=events.Contracts.OrderPlaced \
  --ack-deadline=30 --message-retention-duration=7d --expiration-period=never --project=$PROJECT
```

Added for a dead-letter policy, with one dead-letter topic for the endpoint:

```shell
PROJECT_NUMBER=$(gcloud projects describe $PROJECT --format='value(projectNumber)')
PUBSUB_SERVICE_AGENT="serviceAccount:service-$PROJECT_NUMBER@gcp-sa-pubsub.iam.gserviceaccount.com"

gcloud pubsub topics create sales-dlt --project=$PROJECT
gcloud pubsub subscriptions create sales-dlt --topic=sales-dlt \
  --message-retention-duration=7d --expiration-period=never --project=$PROJECT
gcloud pubsub topics add-iam-policy-binding sales-dlt \
  --member="$PUBSUB_SERVICE_AGENT" --role=roles/pubsub.publisher --project=$PROJECT

for SUB in sales sales-events.Contracts.OrderPlaced; do
  gcloud pubsub subscriptions update $SUB --dead-letter-topic=sales-dlt \
    --max-delivery-attempts=100 --project=$PROJECT
  gcloud pubsub subscriptions add-iam-policy-binding $SUB \
    --member="$PUBSUB_SERVICE_AGENT" --role=roles/pubsub.subscriber --project=$PROJECT
done
```

| | Today | With a dead-letter topic per endpoint | With a dead-letter topic per subscription |
|---|---:|---:|---:|
| Topics | 3 | 4 | 5 |
| Subscriptions | 3 | 4 | 5 |
| Subscriptions with a dead-letter policy | 0 | 2 | 2 |
| IAM bindings for the service agent | 0 | 3 | 4 |
| Installer permissions | `roles/pubsub.editor` | `roles/pubsub.admin` and a project number lookup | `roles/pubsub.admin` and a project number lookup |

### 6. CI

Evidence: documented from the repository, measured on the emulator.

CI runs the transport tests against real Pub/Sub, with a workload identity service account (`.github/workflows/ci.yml`). The test project has a service account with `roles/pubsub.admin` at the project level. This spike did not confirm that it is the CI identity. If it is, that role covers `setIamPolicy` and `resourcemanager.projects.get`. `scripts/Remove-PubSubResources.ps1` deletes topics and subscriptions by prefix. Dead-letter resources named after the endpoint would match, and their bindings go with them.

Each test endpoint would create one more topic and subscription and make a get and a set call for each IAM binding (inferred). Tests can still run on the emulator only if the installer skips IAM there, because the emulator rejects IAM calls. Tests that depend on how `delivery_attempt` counts must run against the real service, because the emulator counts differently.

### 7. Cost

Evidence: documented.

[Dead-letter topics](https://cloud.google.com/pubsub/docs/handling-failures#pricing) lists the fees that apply when Pub/Sub forwards a message: "Publish fees billed to the billing account associated with the project that contains the dead-letter topic" and "Subscription fees for outbound messages billed to the billing account associated with the project containing the subscription with the dead-letter topic property." The [pricing page](https://cloud.google.com/pubsub/pricing) lists no charge for the policy itself. Reading the dead-letter subscription costs normal delivery throughput. Its backlog incurs $0.27 per GiB-month for messages older than one day when retention exceeds one day. With a limit of 100, only messages that NServiceBus failed to handle are forwarded (inferred).

## Cleanup

All resources were created in the test project with the prefix `spike-da-` and deleted afterwards: 77 topics and 84 subscriptions. They were created by the event runs `ev1`, expiry `exp1` and `exp2`, limits `lim1`, retention `ret1`, update `upd1` to `upd9` (without `upd5`), load `load1` and `load2`, endpoints `e2e1` to `e2e3`, and the `gcloud` command check `cmd`. Every IAM binding was set on one of these topics or subscriptions and was deleted with it. No project-level binding was changed; the project's policy had the same three bindings before and after. The emulator container `spike-da-pubsub-emulator` was stopped and removed.

## Sources consulted

- [Delay retries by setting the ack deadline](../decisions/2026-10-15-delayed-retries-ack-deadline.md), [StreamingPull](../decisions/2026-10-20-streaming-pull.md), and [exactly-once delivery](../decisions/2026-10-14-exactly-once-delivery.md) decisions
- [Pull request #22](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/22) and [spike #9](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/9)
- The NServiceBus recoverability transport contract, `docs/recoverability.md` on `docs/recoverability-transport-contract` ([Particular/NServiceBus#8001](https://github.com/Particular/NServiceBus/pull/8001)), and `src/NServiceBus.Core/Recoverability` at commit `6c8b6104d`
- `GetDeliveryAttempts` in the SQS transport's `InputQueuePump.cs`, and ServiceControl's `FailedMessageFactory.cs` and `ErrorIngestionFaultPolicy.cs`
- Google's [dead-letter topics](https://cloud.google.com/pubsub/docs/handling-failures), [RPC reference](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1), [emulator](https://cloud.google.com/pubsub/docs/emulator), and [pricing](https://cloud.google.com/pubsub/pricing) pages, read on October 21, 2026

No private context root was available in this environment.