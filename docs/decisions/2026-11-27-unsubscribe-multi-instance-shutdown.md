# Stop and deregister a pump whose event subscription was deleted

## Context

Every pump has a circuit breaker, including the pumps for event subscriptions. `IsUnrecoverable` logs `NotFound` at `Error`, and after `TimeToWaitBeforeTriggeringCircuitBreaker` (two minutes by default) `ConnectionCircuitBreaker` raises a critical error. The default critical error action stops the endpoint.

All instances of an endpoint share one subscription on each event topic; see [Events](../topology.md#events). The subscription can be deleted while instances still pump it: another instance calls `Unsubscribe`, a deployment step deletes it, or infrastructure-as-code replaces it under the same ID after a setting change that needs the resource recreated. With only the circuit breaker, each other instance would raise a critical error two minutes later. Removing a handler from an endpoint's code deletes nothing. The receiver's subscription listing does not check which handlers are registered, so a subscription without a handler keeps being pumped until something unsubscribes it.

Core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions) says a transport must treat the native subscriptions that exist for an endpoint as authoritative. An event subscription that no longer exists is a subscription that was removed.

## Decision

A pump whose event subscription no longer exists keeps retrying for a grace period, in case the subscription comes back under the same ID. After the grace period, the pump stops and the receiver forgets the subscription.

- Only `NotFound` on an event subscription counts as a deleted subscription. `PermissionDenied` and `FailedPrecondition` arm the circuit breaker, as `NotFound` does on the endpoint's own queue.
- While a `NotFound` streak is shorter than the grace period, the pump backs off, retries, and logs as for any other unrecoverable status, but does not arm the circuit breaker.
- The streak restarts on a successful delivery, on a failure other than `NotFound`, and on a `NotFound` that ends a stream which already delivered a response. A subscription that is recreated and then deleted again before the pump reconnects therefore starts a new streak. A subscription recreated within the grace period is picked up at the next reconnect, because every reconnect opens a new stream.
- When the streak reaches the grace period, the pump logs a warning that names the subscription, reports the deletion to the receiver, and ends its pull loop. The receiver calls `StopSubscriptionPump`, the same method `Unsubscribe` uses, which removes the subscription from its bookkeeping and stops the pump. It does not delete a native subscription.
- The grace period is the circuit breaker threshold, `TimeToWaitBeforeTriggeringCircuitBreaker`. Both settle how long to tolerate sustained trouble before the drastic action for that kind of pump: a critical error for the endpoint's own queue, retiring the pump for an event subscription.

Implemented in [pull request #69](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/69).

## Consequences

- An instance whose event subscription was deleted elsewhere retries for the grace period, then stops pumping it. It does not stop the endpoint, and it keeps pumping every other subscription.
- A subscription deleted and recreated under the same ID within the grace period, as when infrastructure-as-code replaces it, is picked up again by the next reconnect.
- After the grace period, the transport treats a subscription that is still missing as unsubscribed, the same as after a local `Unsubscribe`, as core's contract requires.
- A later `Subscribe` call, from auto-subscribe on a restart or from `IMessageSession.Subscribe` while running, starts a fresh pump.
- If recreation takes longer than the grace period, running instances do not pick the recreated subscription up; see [Events](../topology.md#events) for the restart this needs. A `TimeToWaitBeforeTriggeringCircuitBreaker` longer than the recreation usually takes avoids the restart, but delays the critical error for the endpoint's own queue by the same amount.
- A subscription deleted by mistake stops being pumped after the grace period with one warning and no critical error. Monitoring needs an alert on `Warning` log entries, or on the subscriptions that Pub/Sub reports for the endpoint.
- `SubscriptionPumpTests.cs` covers the pump with `FakeTimeProvider`, and `GooglePubSubMessageReceiverTests.cs` covers the receiver end to end with a short `TimeToWaitBeforeTriggeringCircuitBreaker`.

## Alternative approaches

### Suppress the circuit breaker without stopping the pump

The pump would not arm the circuit breaker for `NotFound` on an event subscription, and would otherwise keep retrying with backoff. This needs no feedback from the pump to the receiver; [pull request #68](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/68) prototyped it.

Rejected because the pump would retry a subscription that does not come back until the instance restarts, logging at `Error` on every attempt, and the transport would still treat a removed subscription as present. Stopping and deregistering reuses `StopSubscriptionPump`, so the feedback channel costs little.
