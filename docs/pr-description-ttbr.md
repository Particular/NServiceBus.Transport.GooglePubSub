# Support TimeToBeReceived

Pub/Sub has no native per-message expiry — unlike Azure Service Bus's `TimeToLive`, there's no broker setting that discards a message after a configured duration. This PR adds `TimeToBeReceived` support by enforcing it ourselves, the same way SQS (and core's own reference Learning transport) handle the identical gap for their broker.

## Change

- `GooglePubSubTransport` now reports `SupportsTTBR: true`.
- `GooglePubSubMessageDispatcher.BuildPubsubMessage` reads `operation.Properties.DiscardIfNotReceivedBefore` and, when set, writes the duration as a reserved attribute, `NServiceBus.Transport.GooglePubSub.TimeToBeReceived`. Applies to both `Send` and `Publish`.
- `MessageProcessor.Process` strips that attribute before anything else runs, and compares `PublishTime + duration` (Pub/Sub's own broker-assigned publish timestamp — the same anchor `SubscriptionRetentionPolicy` already uses for delayed-retry retention checks) against `DateTimeOffset.UtcNow`. An expired message is acknowledged without ever reaching `onMessage`/`onError`, and the discard is logged at `Information`.
- Removed the 6 acceptance-test exclusions this capability gap required (`TimeToBeReceived/*`, `Recoverability/When_message_with_TimeToBeReceived_fails`, `Audit/When_auditing_message_with_TimeToBeReceived`).
- New ADR: `docs/decisions/2026-10-30-time-to-be-received.md`. Also updated `docs/message-headers.md` and `docs/README.md`.

## Design notes

- The literal `NServiceBus.TimeToBeReceived` header core also sets is left untouched — it flows through like any other header. The shared acceptance tests for the error and audit queues rely on reading it back on their own copies, and on `TimeToBeReceived` **not** applying there. Confirmed this holds: neither `MoveToError` nor `RouteToAudit` (absent an explicit, separately configured audit TTBR) re-sets `DiscardIfNotReceivedBefore` on a forwarded copy, and since this transport never populates `ReceiveProperties`, core's `ReceiveProperties`→`DispatchProperties` round-trip has nothing to carry forward either. So a forwarded copy never gets our reserved attribute re-applied, and is never subject to expiry.
- A message with no `PublishTime` is never treated as expired (fails open) rather than failing closed on a field Pub/Sub isn't documented to omit on a delivered message.
- Expiry is checked on every delivery attempt, including redeliveries from our own ack-deadline-based delayed retries — `PublishTime` never changes across those, so a message that outlives its `TimeToBeReceived` mid-retry is caught on its next delivery with no extra mechanism.

## Known limitation: no clock-skew correction

SQS corrects for drift between the local machine's clock and AWS's server clock by reading the `Date` HTTP response header — straightforward for them since it's a REST API. Pub/Sub's client is gRPC-based, and I couldn't find an equivalent:

- The batching `PublisherClient.PublishAsync` our dispatcher uses exposes no response metadata at all.
- The lower-level `PublisherServiceApiClient` does have `CallSettings.ResponseMetadataHandler`, but that only exposes gRPC trailing metadata, not an HTTP-style `Date` header — gRPC doesn't conventionally surface one the way a REST client does.
- Confirming this one way or the other needs a live authenticated call against Pub/Sub, which wasn't available while building this.

So this ships comparing `DateTimeOffset.UtcNow` directly against `PublishTime`, no correction. This mainly matters for endpoints hosted outside Google Cloud with poor NTP discipline — GCE/GKE/Cloud Run/App Engine are NTP-synced against Google's own time servers by default. Documented as a known limitation in the ADR; revisit if it turns out to matter in practice. The fix would be isolated to `MessageProcessor.IsExpired` and wouldn't change the wire format.

## Unrelated, pre-existing issue noticed while verifying

`NServiceBus.Transport.GooglePubSub.AcceptanceTests` fails to build locally with `IDE0055: Fix formatting` on `ConfigureEndpointGooglePubSubTransport.cs(95,2)` — confirmed present on `main` before this branch's changes too (stashed and rebuilt to check), so it's unrelated to this PR. Flagging in case it's blocking CI or just hasn't been noticed.

## Verification

- `NServiceBus.Transport.GooglePubSub.Tests`: 175/175 passing locally, including 6 new tests covering the dispatcher's attribute-writing (set/unset/`MaxValue`) and the processor's expiry handling (expired/not-expired/missing-`PublishTime`).
- `NServiceBus.Transport.GooglePubSub.TransportTests` and the 6 newly un-excluded acceptance tests need a real CI run against Pub/Sub to confirm end-to-end — not runnable from this environment (no GCP credentials). Worth specifically watching `When_TimeToBeReceived_has_expired`, since it relies on actual Pub/Sub delivery taking longer than its 1-second `TimeToBeReceived` — a timing assumption the shared test makes for every transport, not something this design controls.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
