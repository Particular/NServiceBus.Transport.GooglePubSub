# Enforce TimeToBeReceived against each message's own publish time

## Context

NServiceBus enables `TimeToBeReceived` only when the transport reports `TransportDefinition.SupportsTTBR` (see core's [`TimeToBeReceivedMappings`](https://github.com/Particular/NServiceBus/blob/master/src/NServiceBus.Core/Performance/TimeToBeReceived/TimeToBeReceivedMappings.cs)). Core throws at startup if any known message type carries `[TimeToBeReceived]` while the transport reports no support, so this is an all-or-nothing capability, unlike delayed delivery, which core can skip per-test with `Requires.DelayedDelivery()`.

Pub/Sub has no native per-message expiry. Unlike Azure Service Bus's `TimeToLive`, there is no broker setting that discards a message after a configured duration; a subscription's message retention is a single value for every message on it, counted from publish time, and exists to bound storage, not to express an application-level "do not deliver after" constraint.

Other NServiceBus transports solve the same gap as follows:

- **Azure Service Bus** sets the native `TimeToLive` message property, and the broker enforces it; no transport-side code is needed.
- **SQS**, which also has no native per-message expiry, enforces it itself: the dispatcher reads `DispatchProperties.DiscardIfNotReceivedBefore.MaxTime` and stores the duration in its own envelope header. On receive, before the message reaches the pipeline, it compares that duration against SQS's `SentTimestamp` attribute (broker-assigned, not self-reported), corrected for clock skew between the local machine and AWS's server clock, and deletes the message without processing it if expired.
- The **Learning transport**, core's reference implementation for dispatch consistency and delivery properties, follows the same shape: it reads `DiscardIfNotReceivedBefore` at dispatch, stores the duration as its own header, and compares it against the file's creation timestamp on receive, dropping the message before the pipeline runs if expired.

Pub/Sub gives us an equivalent trustworthy anchor: `PubsubMessage.PublishTime`, a broker-assigned timestamp already used by `SubscriptionRetentionPolicy.ForMessage` to bound delayed retries against subscription retention.

SQS's clock-skew correction has no simple equivalent here. It works by reading the HTTP `Date` response header from its REST API. Pub/Sub's client is gRPC-based: the batching `PublisherClient.PublishAsync` the dispatcher uses exposes no response metadata at all, and even `PublisherServiceApiClient`'s lower-level `CallSettings.ResponseMetadataHandler` would only expose gRPC trailing metadata, not an HTTP-style `Date` header, gRPC does not conventionally surface one.

## Decision

The transport reports `SupportsTTBR` and enforces it itself, entirely on the receive side, against each message's own `PublishTime`.

- `PubSubMessageMapper.ToPubsubMessage` reads `operation.Properties.DiscardIfNotReceivedBefore`. When set and less than `TimeSpan.MaxValue`, it writes the duration as the reserved attribute `NServiceBus.Transport.GooglePubSub.TimeToBeReceived`, formatted with `TimeSpan`'s invariant `"c"` format. This applies to both `Send` and `Publish`, since `DispatchProperties` is available on both unicast and multicast operations, and reserves an attribute slot for it the same way it already does for the overflow-length attribute (see [Message headers](../message-headers.md)).
- `MessageProcessor.Process` removes that attribute from the received attributes before anything else runs. When present, it compares elapsed time since `PublishTime` against the duration: `clock.GetUtcNow() - PublishTime > duration`. Subtracting rather than adding `duration` to `PublishTime` avoids overflowing `DateTimeOffset` for a very large but finite `TimeToBeReceived`, since the dispatcher only rejects a duration of exactly `TimeSpan.MaxValue`. A message found expired is acknowledged without ever reaching `onMessage` or `onError`, and the discard is logged at `Information` level.
- A message with no `PublishTime`, or whose `TimeToBeReceived` attribute cannot be parsed back into a `TimeSpan`, is never treated as expired. Neither should happen for a message this transport's dispatcher produced, but failing open is cheaper than throwing out of `Process` over a missing or malformed field from a non-NServiceBus publisher, a bug, or a future format change.
- The clock `MessageProcessor` reads from is an injected `TimeProvider` (`GooglePubSubMessageReceiver` passes `TimeProvider.System`, the same instance `SubscriptionRetentionPolicy` already uses). No clock-skew correction is applied yet - the receiving machine's clock is compared directly against Pub/Sub's `PublishTime` - but this gives a single, already-tested seam to add one later, and lets tests assert the exact expiry boundary with a fixed clock instead of margins against the real one.
- The transport does not touch the literal `NServiceBus.TimeToBeReceived` header core also sets on the message. It survives like any other header and is what the shared acceptance tests for the error queue and audit queue read back to assert their own copies do **not** inherit expiry (see Consequences).

## Consequences

- `When_TimeToBeReceived_has_expired(_convention)`, `When_TimeToBeReceived_has_not_expired`, `When_TimeToBeReceived_used_with_unobtrusive_mode`, `When_message_with_TimeToBeReceived_fails`, and `When_auditing_message_with_TimeToBeReceived` no longer need excluding from the acceptance-tests project.
- Neither `MoveToError`'s routing context nor `RouteToAudit`'s (absent an explicit, separately configured audit TTBR) sets `DiscardIfNotReceivedBefore` on a forwarded copy, and this transport does not populate `ReceiveProperties`, so core's `ReceiveProperties`-to-`DispatchProperties` round-trip has nothing to copy forward. A message forwarded to the error or audit queue is never tagged with the reserved attribute again, so it is never subject to expiry there, matching what `When_message_with_TimeToBeReceived_fails` and `When_auditing_message_with_TimeToBeReceived` require. If this transport ever starts populating `ReceiveProperties` for an unrelated reason, this needs rechecking.
- Without clock-skew correction, a receiving machine with a clock meaningfully ahead of or behind Pub/Sub's can discard a message early or late relative to the configured `TimeToBeReceived`. This mainly affects endpoints hosted outside Google Cloud with poor NTP discipline; GCE, GKE, Cloud Run, and App Engine are NTP-synced against Google's time servers by default.
- A message's expiry is independent of delivery attempts: `PublishTime` never changes across redeliveries, including the ack-deadline-based delayed retries described in [Delay retries by setting the ack deadline of the received message](2026-10-15-delayed-retries-ack-deadline.md), so a message that outlives its `TimeToBeReceived` while waiting out a delayed retry is discarded on its next delivery without an extra mechanism.
- A consumer reading the subscription without NServiceBus sees the reserved attribute on any message carrying a `TimeToBeReceived` constraint and must ignore it, the same caveat `docs/message-headers.md` already states for other transport-internal attributes.

## Alternative approaches

### Match SQS's clock-skew correction exactly

Rejected for now: it requires bypassing the batching `PublisherClient` for the lower-level `PublisherServiceApiClient` (or adding a second, otherwise-unneeded call solely to read response metadata), for a correction whose availability over gRPC is unconfirmed. Revisit if real-world clock drift turns out to matter; the fix is isolated to the `TimeProvider` `MessageProcessor` already takes and does not change the wire format.

### Enforce expiry at dispatch time instead of receive time

Dropping a message before it is ever published would save the publish call, but core doesn't offer that hook for an arbitrary elapsed-time check outside the dispatcher, and the only trustworthy "already received" signal is the broker's publish time, which by definition only exists after the message is published. Enforcing on receive also means a message sitting unconsumed on a topic with no subscribers is still expired correctly once a subscription does exist.

### Treat a missing `PublishTime` or an unparseable `TimeToBeReceived` attribute as already expired

Rejected for `PublishTime`: Pub/Sub is not documented to omit it on a delivered message, so this would only fail closed on an unobserved edge case, trading a hypothetical, undocumented safety net for making every receive path depend on a field that has never been seen missing.

Rejected for an unparseable attribute too, for the same reason: this transport's dispatcher never writes one that `TimeSpan.TryParseExact` can't read back. A value it can't parse only comes from a non-NServiceBus publisher sharing the topic or a bug, and failing closed there would discard a message instead of raising a visible error - the wrong trade-off for an input this transport doesn't control.
