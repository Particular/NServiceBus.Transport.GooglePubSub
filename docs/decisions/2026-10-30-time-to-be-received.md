# Enforce TimeToBeReceived against each message's own publish time

## Context

NServiceBus enables `TimeToBeReceived` only when the transport reports `TransportDefinition.SupportsTTBR` (see core's [`TimeToBeReceivedMappings`](https://github.com/Particular/NServiceBus/blob/master/src/NServiceBus.Core/Performance/TimeToBeReceived/TimeToBeReceivedMappings.cs)). Core throws at startup if any known message type carries `[TimeToBeReceived]` while the transport reports no support, so this is an all-or-nothing capability, unlike delayed delivery, which core can skip per-test with `Requires.DelayedDelivery()`.

Pub/Sub has no native per-message expiry: a subscription's message retention is a single value for every message on it, counted from publish time, and exists to bound storage, not to express an application-level "do not deliver after" constraint.

Other NServiceBus transports handle expiry in one of two ways:

- Azure Service Bus sets the native `TimeToLive` message property, and the broker enforces it.
- SQS and the Learning transport enforce it themselves. The dispatcher stores the `DiscardIfNotReceivedBefore` duration in a transport header. On receive, before the pipeline runs, the transport compares that duration against a timestamp the sender does not supply (SQS's broker-assigned `SentTimestamp`, or the Learning transport's file creation time) and drops the message if it has expired. SQS also corrects for clock skew between the local machine and AWS, using the HTTP `Date` response header.

Pub/Sub provides an equivalent broker-assigned anchor: `PubsubMessage.PublishTime`, which `SubscriptionRetentionPolicy.ForMessage` already uses to bound delayed retries against subscription retention. Comparing it with the receiving machine's clock makes expiry depend on how far that clock has drifted from Pub/Sub's. The Pub/Sub service sends a `date` header with its unary responses, and `CallSettings.ResponseMetadataHandler` exposes it. The header has whole-second resolution and is stamped before the response travels back, so one reading measures drift no more precisely than about one second plus response latency.

## Decision

The transport reports `SupportsTTBR` and enforces it itself, entirely on the receive side, against each message's own `PublishTime`.

- `PubSubMessageMapper.ToPubsubMessage` reads `operation.Properties.DiscardIfNotReceivedBefore`. When set and less than `TimeSpan.MaxValue`, it writes the duration as the reserved attribute `NServiceBus.Transport.GooglePubSub.TimeToBeReceived`, formatted with `TimeSpan`'s invariant `"c"` format. This applies to both `Send` and `Publish`, since `DispatchProperties` is available on both unicast and multicast operations, and reserves an attribute slot for it the same way it already does for the overflow-length attribute (see [Message headers](../message-headers.md)).
- `MessageProcessor.Process` removes that attribute from the received attributes before anything else runs. When present, it compares elapsed time since `PublishTime` against the duration: `now - PublishTime > duration`, where `now` comes from `ServerClockOffset.GetCorrectedUtcNow()`. Subtracting rather than adding `duration` to `PublishTime` avoids overflowing `DateTimeOffset` for a very large but finite `TimeToBeReceived`, since the dispatcher only rejects a duration of exactly `TimeSpan.MaxValue`. A message found expired is acknowledged without ever reaching `onMessage` or `onError`, and the discard is logged at `Information` level with its `PublishTime` and the `now` used for the comparison, so a reader can tell a message that was genuinely late from one discarded by a receiving clock that runs ahead of Pub/Sub's.
- A message with no `PublishTime`, or whose `TimeToBeReceived` attribute cannot be parsed back into a `TimeSpan`, is never treated as expired. Neither should happen for a message this transport's dispatcher produced, but failing open is cheaper than throwing out of `Process` over a missing or malformed field from a non-NServiceBus publisher, a bug, or a future format change.
- `MessageProcessor` requires a `ServerClockOffset` and reads the time only from it. `ServerClockOffset` wraps a `TimeProvider` (`GooglePubSubMessageReceiver` passes `TimeProvider.System`, the same instance `SubscriptionRetentionPolicy` uses), so tests can assert the exact expiry boundary with a fixed clock instead of margins against the real one.
- `ServerClockOffset` estimates the drift between that clock and Pub/Sub's. `GooglePubSubMessageReceiver` creates one for the receiver's `MessageProcessor`, because drift belongs to the machine rather than to a subscription. Every `SubscriptionPump` takes the offset from the processor it is given, so the processor and all pumps share one instance. Each pump sets `ServerClockOffset.Record` as the `CallSettings.ResponseMetadataHandler` of the `Acknowledge` and `ModifyAckDeadline` calls it already makes while receiving.
- `Record` takes the middle of the second named in the `date` header as the server's time, because the header truncates to the second, and stores the difference from the local clock. Each reading replaces the previous one. A difference under one second is stored as zero: on a synced clock, readings fall within about half a second either way plus response latency, and applying them would add error instead of removing it. When the header is missing or cannot be parsed, `Record` keeps the previous value, so expiry uses the uncorrected clock until a reading arrives.
- The transport does not touch the literal `NServiceBus.TimeToBeReceived` header core also sets on the message. It survives like any other header and is what the shared acceptance tests for the error queue and audit queue read back to assert their own copies do not inherit expiry (see Consequences).

## Consequences

- `When_TimeToBeReceived_has_expired(_convention)`, `When_TimeToBeReceived_has_not_expired`, `When_TimeToBeReceived_used_with_unobtrusive_mode`, `When_message_with_TimeToBeReceived_fails`, and `When_auditing_message_with_TimeToBeReceived` no longer need excluding from the acceptance-tests project.
- Neither `MoveToError`'s routing context nor `RouteToAudit`'s (absent an explicit, separately configured audit TTBR) sets `DiscardIfNotReceivedBefore` on a forwarded copy, and this transport does not populate `ReceiveProperties`, so core's `ReceiveProperties`-to-`DispatchProperties` round-trip has nothing to copy forward. A message forwarded to the error or audit queue is never tagged with the reserved attribute again, so it is never subject to expiry there, matching what `When_message_with_TimeToBeReceived_fails` and `When_auditing_message_with_TimeToBeReceived` require. If this transport ever starts populating `ReceiveProperties` for an unrelated reason, this needs rechecking.
- Expiry is accurate to about one second plus response latency, which is accepted. Drift under one second is not corrected, and larger drift is corrected to within about half a second plus latency, so a message can be discarded up to about a second early or late. This matters only for a `TimeToBeReceived` of a few seconds.
- No correction applies until the first `Acknowledge` or `ModifyAckDeadline` response after the receiver starts, so messages in the first batch are checked against the uncorrected clock. Drift large enough to matter there mainly affects endpoints hosted outside Google Cloud without reliable NTP. GCE, GKE, Cloud Run, and App Engine are NTP-synced against Google's time servers by default.
- A message's expiry is independent of delivery attempts: `PublishTime` never changes across redeliveries, including the ack-deadline-based delayed retries described in [Delay retries by setting the ack deadline of the received message](2026-10-15-delayed-retries-ack-deadline.md), so a message that outlives its `TimeToBeReceived` while waiting out a delayed retry is discarded on its next delivery without an extra mechanism.
- A consumer reading the subscription without NServiceBus sees the reserved attribute on any message carrying a `TimeToBeReceived` constraint and must ignore it, the same caveat `docs/message-headers.md` already states for other transport-internal attributes.

## Alternative approaches

### Wrap the gRPC channel with a `CallInvoker` interceptor instead of per-call `CallSettings`

Rejected: `ClientBuilderBase<TClient>` offers `CreateCallInvoker()` and `CreateCallInvokerAsync()` as `protected virtual` hooks for this, but `SubscriberServiceApiClientBuilder` is `sealed`, so there is no subclass to override them on. A per-call `CallSettings.ResponseMetadataHandler` needs no subclassing and reaches only the calls `SubscriptionPump` already makes.

### Add a dedicated call solely to measure drift

Rejected: `SubscriptionPump` calls `Acknowledge` and `ModifyAckDeadline` continuously while receiving, and their responses already carry the `date` header. A separate call or a periodic timer would add a round trip without adding information.

### Apply each measured difference as is

Rejected: the header truncates to the second, and the local clock is read after the response arrives. On a clock that is already synced, the raw difference is between zero and one second plus response latency, always in the direction of the local clock looking ahead. Applying it would make every expiry check up to about a second late on the hosts that need no correction.

### Enforce expiry at dispatch time instead of receive time

Dropping a message before it is ever published would save the publish call, but core doesn't offer that hook for an arbitrary elapsed-time check outside the dispatcher, and the only trustworthy "already received" signal is the broker's publish time, which by definition only exists after the message is published.

### Treat a missing `PublishTime` or an unparseable `TimeToBeReceived` attribute as already expired

Rejected for `PublishTime`: Pub/Sub is not documented to omit it on a delivered message, so this would only fail closed on an unobserved edge case, trading a hypothetical, undocumented safety net for making every receive path depend on a field that has never been seen missing.

Rejected for an unparseable attribute too, for the same reason: this transport's dispatcher never writes one that `TimeSpan.TryParseExact` can't read back. A value it can't parse only comes from a non-NServiceBus publisher sharing the topic or a bug, and failing closed there would discard a message instead of raising a visible error, which is the wrong trade-off for an input this transport doesn't control.

Implemented in [pull request #43](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/43). Clock-skew correction added in [pull request #90](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/90).
