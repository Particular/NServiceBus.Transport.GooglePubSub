# Exactly-once delivery

## Context

Pub/Sub subscriptions have an optional `EnableExactlyOnceDelivery` setting. It changes the semantics of the Acknowledge and ModifyAckDeadline RPCs that a subscriber uses to ack, nack, or extend the lease on a message:

- **Disabled (default).** The service does not guarantee that a successful acknowledgment prevents redelivery. Redelivery also happens when a subscriber nacks or lets the ack deadline expire.
- **Enabled.** The server tracks ack-ID validity per lease. Ack/ModifyAckDeadline become definitive: a stale ack ID (for example, because the lease already expired and a new delivery attempt is in flight) returns a classified failure (`PERMANENT_FAILURE_INVALID_ACK_ID` and similar) instead of silently succeeding. This removes the spurious-duplicate class described above. It does **not** remove legitimate redeliveries from a nack or deadline expiry, and it does not cover publish-side duplicates - a retried publish can still reach the subscriber as a distinct delivery. The guarantee only holds when the subscriber connects to Pub/Sub in the same region as the subscription, and exactly-once subscriptions carry materially higher publish-to-subscribe latency than a standard subscription. See [Google's exactly-once delivery documentation](https://cloud.google.com/pubsub/docs/exactly-once-delivery) for the full semantics.

Separately, NServiceBus's own delivery guarantee for this transport is at-least-once. [`GooglePubSubTransport.GetSupportedTransactionModes`](../../src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransport.cs) only offers `None` and `ReceiveOnly`, the mode under which a handler may be invoked more than once for the same message and must be idempotent. Where a transport supports it, the Outbox feature is NServiceBus's mechanism for exactly-once *business* effects without requiring a distributed transaction: it commits a dedup record and the handler's outgoing operations atomically with application data in one local transaction. It is designed to tolerate broker redelivery rather than depend on the broker not redelivering. Immediate retries set a zero ack deadline; delayed retries set the requested ack deadline. Both rely on broker redelivery. Exactly-once delivery changes none of this.

[`SubscriptionPump`](../../src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs) calls `Acknowledge` and `ModifyAckDeadline` through `SubscriberServiceApiClient` and logs RPC failures. Its lease management supports [delayed retries](2026-10-15-delayed-retries-ack-deadline.md).

## Decision

Do not expose `EnableExactlyOnceDelivery` as a transport option. `PubSubInstaller.CreateSubscriptionIfMissing` creates subscriptions without it set.

Reasons:

- Exactly-once delivery does not change what NServiceBus itself guarantees. Handlers must already be idempotent, and Outbox - not the broker - is how NServiceBus achieves real exactly-once effects. The setting only removes one narrow class of broker-internal duplicate delivery. It does nothing about redeliveries from recoverability nacks, crashes between processing and acking, or publish-side duplicates, which remain the dominant real-world causes of reprocessing. Presenting this as a transport-level switch risks implying it relaxes idempotent-handler/Outbox discipline, which it does not.
- The guarantee only holds when the subscriber connects to Pub/Sub in the same region as the subscription. The transport cannot verify or enforce that for every deployment shape it might run under (multi-region, on-premises, outside Google Cloud), so the setting could silently not hold for a deployment that believes it does.
- The pump logs completion RPC failures but does not distinguish expired ack IDs from other failures. An exactly-once option would need explicit failure-handling guidance.
- Exactly-once subscriptions carry materially higher publish-to-subscribe latency, a real operational cost for a guarantee that does not change the processing model NServiceBus already requires.

## Consequences

- Applications cannot enable Pub/Sub's exactly-once delivery through this transport. Externally managed subscription settings do not change the transport's at-least-once processing guarantee.
- Applications must handle duplicate processing through idempotent handlers or the Outbox, where configured.

## Alternative approaches

### Support exactly-once delivery as an opt-in transport option

This would require:

1. A new option, for example `EnableExactlyOnceDelivery` (`bool`, default `false`), on `GooglePubSubTransportOptions`, threaded through `GooglePubSubTransportSettings` to wherever subscriptions are created.
2. Setting `Subscription.EnableExactlyOnceDelivery` in `PubSubInstaller.CreateSubscriptionIfMissing` when the option is set, and reconsidering the installer's hardcoded `AckDeadlineSeconds = 30`. Google recommends a longer deadline for exactly-once subscriptions, 60 seconds by default, to avoid network-induced false redeliveries.
3. Defining how the pump handles expired ack IDs and other completion RPC failures. An acknowledgment failure occurs after the handler has run, so handling it cannot undo the processing.
4. Reviewing the pump's lease renewal interval and extension duration for exactly-once subscriptions.
5. Documenting the regional-pinning requirement and latency cost so applications understand the guarantee's actual scope before enabling it.

Rejected for the reasons under Decision. Worth revisiting only if a concrete need surfaces that handler idempotency and Outbox do not already address, or if the transport later supports pinning subscribers to a Pub/Sub locational endpoint as a first-class feature, which the exactly-once guarantee depends on.
