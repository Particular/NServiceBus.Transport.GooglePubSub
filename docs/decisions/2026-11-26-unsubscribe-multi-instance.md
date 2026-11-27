# Don't raise a critical error for a deleted event subscription

## Context

Every pump has the circuit breaker, including the pumps for event subscriptions. [`IsUnrecoverable`](../../src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs) logs `NotFound` at `Error`, and after two minutes [`ConnectionCircuitBreaker`](../../src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs) raises a critical error. The default critical error action stops the endpoint.

All instances of an endpoint share one subscription on each event topic; see [Events](../topology.md#events). `Unsubscribe` on one instance stops that instance's pump and deletes the subscription. The other instances keep pumping it. Two minutes later each of them raises a critical error. Deleting an event subscription during deployment, while instances of the previous version still run, has the same result.

Core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions) says a transport must treat the native subscriptions that exist for an endpoint as authoritative. An event subscription that no longer exists is a subscription that was removed.

This is rectified once an erroring instance restarts: `FindExistingSubscriptionIds` no longer finds the deleted subscription, so the restarted instance pumps nothing for it unless something subscribes again. If the handler was also removed, nothing tries. If the handler is still registered, auto-subscribe (NServiceBus's default) or a later `Subscribe` call recreates the subscription, because creating a subscription does not depend on installers; see [Events](../topology.md#events). `Unsubscribe` is a method call independent of the handler's presence - calling it does not imply the handler, or the event type's registration, was removed too, and a restart with the handler still registered can recreate the very subscription that was deleted.

## Decision

A pump no longer arms the circuit breaker for `NotFound` on an event subscription.

- `SubscriptionPump` takes a new `isEventSubscription` flag. `GooglePubSubMessageReceiver.BuildAndStartPump` sets it from `subscriptionId != ReceiveAddress`, which it already has.
- `IsDeletedSubscription` matches only `StatusCode.NotFound`, distinct from `IsUnrecoverable`'s broader set (`NotFound`, `PermissionDenied`, `FailedPrecondition`).
- In `PullMessages`, when `isEventSubscription` is true and the failure is `IsDeletedSubscription`, the pump does not call `circuitBreaker.OnFailure`. Everything else is unchanged: it still logs at `Error` through `LogStreamFailedUnrecoverably`, still backs off and reconnects, capped at `MaxReconnectBackoff`.
- The main queue's own pump is unaffected: `isEventSubscription` is `false` for it, so `NotFound` still arms the circuit breaker exactly as before.
- `PermissionDenied` and `FailedPrecondition` on an event subscription still arm the circuit breaker too. Only `NotFound` has the benign "another instance unsubscribed" explanation; the other two statuses point at a real misconfiguration (IAM, a precondition) that deserves the same attention as today.

## Consequences

- An instance whose event subscription was deleted elsewhere keeps running: it retries the failed `StreamingPull` call at most every 30 seconds, logging at `Error` each time, until it is restarted or redeployed. It does not stop the endpoint, and it does not stop pumping other subscriptions.
- The pump does not resolve the underlying condition itself. It does not detect that the subscription is gone for good, stop itself, or deregister from the receiver - it keeps retrying until the instance restarts. Restarting always clears the stuck pump, because `FindExistingSubscriptionIds` will not find a deleted subscription and so will not start a pump for it again. Whether the subscription itself comes back depends on what restarts with it: if the handler is still registered and auto-subscribe runs (or something calls `Subscribe` later), the subscription is recreated; if the handler was removed, or nothing re-subscribes, the instance simply stops receiving that event from then on, without error.
- This is accepted because a restart is always available as a corrective action, and no longer stopping an otherwise-healthy instance over a condition this common - another instance's `Unsubscribe`, a rolling deployment - is preferable even though it does not resolve the condition on its own. An event subscription that stays missing for a reason no one intended to be permanent - a mistaken delete, a bug in unsubscribe logic, `Unsubscribe` called without removing the handler and no restart to recreate it - now logs at `Error` indefinitely instead of eventually stopping the endpoint. A dashboard or alert on `Error`-level logs is the way to notice this instead of the critical error/endpoint-stop signal used today.
- This does not fully satisfy core's contract in the strongest sense: it stops the spurious critical error, but the pump still treats the subscription as something to keep retrying rather than actively recognizing its own removal and deregistering. See [Gracefully stop and deregister the pump](#gracefully-stop-and-deregister-the-pump) below.
- `DeletedSubscription_PersistsPastThreshold_RaisesCriticalError`-style tests in `SubscriptionPumpTests.cs` cover both sides: the main queue still raises on `NotFound`, an event subscription does not, and an event subscription still raises on `PermissionDenied`.

## Alternative approaches

### Suppress NotFound for every pump, including the main queue

Simpler: no `isEventSubscription` distinction needed at all. Rejected because the main queue's own subscription disappearing is a different, more serious situation with no benign explanation: it means the endpoint cannot receive anything. Silently never raising a critical error for it removes the one signal (critical error, endpoint stop) that today makes that misconfiguration hard to miss.

### Gracefully stop and deregister the pump

On `NotFound` for an event subscription, the pump could stop both its loops and tell `GooglePubSubMessageReceiver` to remove it from `pumps`/`subscriptionIds`, reusing the bookkeeping `StopSubscriptionPump` already does. This would satisfy core's contract directly, the subscription's absence would make the transport actually stop treating it as subscribed, and would avoid the indefinite retry loop. Rejected for now: it needs a feedback channel from the pump back to the receiver and coordinated shutdown of `PullMessages` and `RenewLeases` together, which is more code for a condition already expected to resolve itself on the next restart. Worth revisiting if the self-resolving assumption turns out not to hold in practice, or if the ongoing retry/log volume proves to be a problem.
