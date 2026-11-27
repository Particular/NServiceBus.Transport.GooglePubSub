# Stop and deregister a pump whose event subscription was deleted

## Context

Every pump has the circuit breaker, including the pumps for event subscriptions. `IsUnrecoverable` logs `NotFound` at `Error`, and after two minutes `ConnectionCircuitBreaker` raises a critical error. The default critical error action stops the endpoint.

All instances of an endpoint share one subscription on each event topic; see [Events](../topology.md#events). Deleting it - another instance calling `Unsubscribe`, or a deployment step deleting it directly - affects every other instance still pumping it. Two minutes later each of them raises a critical error. Dropping the handler from an endpoint's code does not by itself delete anything: the receiver's subscription listing does not check which handlers are currently registered, so an orphaned subscription with no handler left keeps being pumped until something explicitly unsubscribes it.

Core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions) says a transport must treat the native subscriptions that exist for an endpoint as authoritative. An event subscription that no longer exists is a subscription that was removed.

## Decision

A pump whose event subscription no longer exists stops itself and tells the receiver to forget it, instead of retrying forever.

- `SubscriptionPump` takes a new `subscriptionDeleted` delegate, `Action<string, CancellationToken>?`. It is `null` for the main queue's own pump and non-null for an event subscription's pump; `GooglePubSubMessageReceiver.BuildAndStartPump` decides which from `subscriptionId != ReceiveAddress`, which it already has.
- `IsDeletedSubscription` matches only `StatusCode.NotFound`, distinct from `IsUnrecoverable`'s broader set (`NotFound`, `PermissionDenied`, `FailedPrecondition`). `PermissionDenied` and `FailedPrecondition` still arm the circuit breaker as before - only `NotFound` has the benign "the subscription is gone" explanation.
- In `PullMessages`, when `subscriptionDeleted` is set and the failure `IsDeletedSubscription`, the pump logs a warning naming the subscription, invokes `subscriptionDeleted` with its own subscription ID, and returns - ending its pull loop for good, without backing off, retrying, or arming the circuit breaker.
- `GooglePubSubMessageReceiver` passes `(id, ct) => { _ = StopSubscriptionPump(id, ct); }` as that delegate. `StopSubscriptionPump` already does exactly what is needed here - remove the subscription from `subscriptionIds` and `pumps`, stop the pump (both its pull loop, already ended, and its lease renewal loop), and track the stop in `unsubscribeStops` so `StopReceive` waits for it - because it is the same method the subscription manager already calls from `Unsubscribe`. The only difference is this call never deletes a native subscription, since it is already gone.
- The main queue's own pump is unaffected: `subscriptionDeleted` is `null` for it, so `NotFound` still arms the circuit breaker exactly as before.

## Consequences

- An instance whose event subscription was deleted elsewhere stops pumping it almost immediately (on the next stream failure) instead of after a two-minute critical-error threshold, and never stops the endpoint over it. It keeps pumping every other subscription normally.
- This directly satisfies core's contract: once the subscription is gone, the transport stops treating it as subscribed, the same as if `Unsubscribe` had been called locally. It does not merely avoid the symptom the way suppressing the circuit breaker would.
- `GooglePubSubMessageReceiver`'s existing `pumps`/`subscriptionIds` bookkeeping, and `StopSubscriptionPump`'s existing stop-and-forget logic, are reused as-is. A later `Subscribe` call - from auto-subscribe on a restart, or from `IMessageSession.Subscribe` while running - is not blocked by a stale completed entry, and starts a fresh pump, same as after an explicit `Unsubscribe`.
- `Stop` on a pump whose pull loop already ended on its own works the same as on one stopped from outside: it awaits the already-completed loop, drains in-flight handlers, then stops lease renewal and disposes its cancellation sources. No special-casing was needed.
- An event subscription missing for a reason no one intended to be permanent - a mistaken delete, a bug in unsubscribe logic, `Unsubscribe` called without removing the handler and no restart or later `Subscribe` call to recreate it - now stops being pumped silently rather than eventually raising a critical error. A warning is logged once, naming the subscription; nothing escalates further, and there is no critical-error/endpoint-stop signal to notice this by. A dashboard or alert on `Warning`-level logs, or on the subscription count a monitoring tool reads from Pub/Sub directly, is the way to notice this instead.
- `SubscriptionPumpTests.cs` covers the pump in isolation: the main queue still raises on `NotFound`; an event subscription's pull loop ends and the callback fires exactly once, without raising; an event subscription still raises on `PermissionDenied`. `GooglePubSubMessageReceiverTests.cs` covers the receiver end to end: the subscription is forgotten, the main queue keeps running, and a later `Subscribe` creates a fresh pump rather than being blocked by the stale entry.

## Alternative approaches

### Suppress the circuit breaker without stopping the pump

The pump could simply not arm the circuit breaker for `NotFound` on an event subscription, keeping its existing retry-forever-with-backoff loop otherwise unchanged. This is less code - no `subscriptionDeleted` delegate, no reuse of `StopSubscriptionPump` - and was [prototyped on a sibling branch](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/68) as a smaller, narrower fix.

Rejected in favor of this decision because it leaves the pump retrying a subscription that will not come back until the instance restarts, logging at `Error` every attempt indefinitely, and does not satisfy core's contract in the stronger sense described above - the transport still treats a removed subscription as present. Stopping and deregistering costs a feedback channel from the pump to the receiver, but that turned out to be small, because `StopSubscriptionPump`'s existing coordinated shutdown and bookkeeping cleanup were already exactly what was needed, with nothing to add beyond calling it.
