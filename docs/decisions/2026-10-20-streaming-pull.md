# Receive via SubscriberServiceApiClient's StreamingPull, not SubscriberClient

## Context

`GooglePubSubMessageReceiver` received messages through the high-level `SubscriberClient`, which manages flow control (concurrency) and ack-deadline auto-extension (lease renewal) entirely inside the client. Neither is configurable at runtime: `PubSubClientFactory.CreateSubscriberClientAsync` never sets `SubscriberClient.Settings`, so both run on the client's own internal defaults, and nothing in the transport can reach in and change them once the client has started.

This left two gaps:

- `GooglePubSubMessageReceiver.ChangeConcurrency` - called by NSB's [automatic rate-limiting recoverability feature](https://docs.particular.net/nservicebus/recoverability/#automatic-rate-limiting) (`OnConsecutiveFailures`), which switches to processing one message at a time once consecutive failures cross a configured threshold and switches back once a message is processed successfully, restarted the `SubscriberClient` but had no way to pass the new `PushRuntimeSettings.MaxConcurrency` into it. Concurrency never actually changed.
- There was no way to cap how long the client kept auto-extending an in-flight message's ack deadline. Azure Service Bus and Amazon SQS both let their NSB transports bound this ([`MaxAutoLockRenewalDuration`](https://docs.particular.net/transports/azure-service-bus/configuration), defaulting to 5 minutes, and [`MaxAutoMessageVisibilityRenewalDuration`](https://docs.particular.net/transports/sqs/configuration-options), also defaulting to 5 minutes); this transport had no equivalent.

NServiceBus core's documented receiver contract ([Particular/NServiceBus#7997](https://github.com/Particular/NServiceBus/pull/7997)) requires concurrency to be enforced once per receiver, not left to an opaque per-source default, and requires lease renewal to cover messages still waiting for a processing slot, not just messages already being processed. `SubscriberClient` gives the transport no hook to implement either requirement.

`SubscriberServiceApiClient`, the lower-level client `PubSubClientFactory` already builds for topic and subscription administration (see [client construction](2026-10-11-client-construction.md)), exposes per-message `Acknowledge` and `ModifyAckDeadline` RPCs directly. Building the pump on top of it lets the transport own concurrency and lease renewal itself instead of delegating to `SubscriberClient`'s internals.

Having decided to move onto `SubscriberServiceApiClient`, two ways to pull messages were available: its unary `Pull` RPC, and `StreamingPull`. A unary-`Pull` loop (one `Pull` call, wait for its response, process, issue the next) is bound by the round-trip latency of each RPC, not by `MaxConcurrency`: a concurrency slot can sit idle waiting on the next round trip rather than on message availability, so raising `MaxConcurrency` would not proportionally raise throughput.

Google's documentation addresses this directly. The [Pull a subscription](https://docs.cloud.google.com/pubsub/docs/pull) guide states: "To achieve high throughput and low latency with the Pull API, you must have multiple simultaneous outstanding requests... New requests are created when old requests receive a response," and that "[a]rchitecting such a solution is error-prone and hard to maintain." It recommends StreamingPull instead: "We recommend that you use the StreamingPull API for such use cases."

`SubscriberServiceApiClient.StreamingPull` exposes a long-lived, bidirectional gRPC stream: the client writes a single initial `StreamingPullRequest` (subscription, initial ack deadline, flow control) and then reads a continuous sequence of `StreamingPullResponse` message batches, without issuing further requests to keep messages flowing. `StreamingPullRequest` also carries `AckIds`, `ModifyDeadlineAckIds`, and `ModifyDeadlineSeconds` fields, letting acknowledgment and deadline extension travel over the same stream as an alternative to separate unary RPCs. The same guide states: "Use unary Acknowledge and ModifyAckDeadline RPCs when you receive messages using these APIs," without distinguishing Pull from StreamingPull.

It also explains why a stream needs reconnect handling at all: "The Pub/Sub servers recurrently close the connection after a time period to avoid a long-running sticky connection," and "the client library automatically reopens a StreamingPull connection." A pump built directly on `SubscriberServiceApiClient`, rather than on a client library's own `SubscriberClient`, has to take on that reopening itself, and must distinguish a clean close from an actual failure requiring backoff.

## Decision

Move subscription receiving off `SubscriberClient` onto `SubscriberServiceApiClient`, pulling messages over a `StreamingPull` connection rather than unary `Pull`.

- `GooglePubSubMessageReceiver` owns a `SemaphoreSlim` sized from `PushRuntimeSettings.MaxConcurrency`, shared across every `SubscriptionPump` it creates, and replaces it (a `SemaphoreSlim`'s capacity cannot change in place) after `StopReceive` on every [`ChangeConcurrency`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageReceiver.cs#L143-L162) call, so the rate-limiting feature actually takes effect.
- `SubscriptionPump` runs its own [lease-renewal loop](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L250-L271), extending each in-flight message's ack deadline until [`GooglePubSubTransportOptions.MaxAutoLeaseRenewalDuration`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportOptions.cs#L70-L94) (default 60 minutes, matching the hour Pub/Sub's client libraries [extend to by default](https://docs.cloud.google.com/pubsub/docs/lease-management)) is reached, at which point it [logs a warning and stops renewing that message](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L273-L298) rather than extending indefinitely.
- On start, and after every reconnect, the pump [opens one `StreamingPull` stream and writes a single initial `StreamingPullRequest`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L131-L157) carrying the subscription name, the initial ack deadline (`StreamAckDeadlineSeconds`), a `ClientId` that stays stable across reconnects of the same pump, and flow control (`MaxOutstandingMessages = maxConcurrency`). Flow control caps how far the service prefetches ahead of the pump's own `MaxConcurrency`, meeting the receiver-contract requirement above without the pump needing to throttle the pull itself.
- Received messages are read via `await foreach` over `stream.GetResponseStream()` and handed to the concurrency-limiter/lease-renewal machinery above. A message's lease is tracked from the moment it is read off the stream, not from when a concurrency slot frees up, so a message still queued for a slot continues to have its ack deadline renewed.
- Acknowledge and ack-deadline renewal use the unary `Acknowledge`/`ModifyAckDeadline` RPCs, in [`Complete`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L221-L248) and [`RenewDueLeases`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L301-L329) respectively, rather than the stream's own `AckIds`/`ModifyDeadlineAckIds` fields.
- The response stream ending is handled by [a reconnect loop](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L96-L126): a clean end of the stream (Google's periodic close) resets backoff to zero and reconnects immediately; an exception backs off exponentially, capped at 30 seconds, and logs a warning.

Concurrency gating and lease renewal are two separate mechanisms running independently against the same `leases` dictionary, which is easy to lose track of in prose. The two diagrams below trace each one on its own.

**Concurrency gating for one message**, from the moment it arrives on the stream to completion:

```mermaid
sequenceDiagram
    participant PS as Pub/Sub service
    participant RS as RunStream
    participant L as leases dictionary
    participant CL as concurrencyLimiter (SemaphoreSlim)
    participant WS as WaitForSlotAndProcess
    participant PM as ProcessMessage
    participant MP as MessageProcessor
    participant API as SubscriberServiceApiClient

    PS->>RS: StreamingPullResponse (message, ackId)
    RS->>L: record lease (ReceivedAt = now)
    RS->>WS: start processing (fire-and-forget)
    Note over RS: RunStream's own loop moves on immediately -<br/>it does not wait for WaitForSlotAndProcess
    WS->>CL: WaitAsync(pullCancellation.Token)
    alt slot acquired
        CL-->>WS: slot granted
        WS->>PM: process(message)
        PM->>MP: Process(message)
        MP-->>PM: outcome (Ack / Nack)
        PM->>API: Acknowledge or ModifyAckDeadline
        PM->>L: remove lease
        PM->>CL: Release()
    else pump stopping (pullCancellation canceled)
        CL-->>WS: OperationCanceledException
        WS-->>WS: return - lease is left to lapse naturally
    end
```

The lease is recorded before the slot wait, not after, which is why a message still queued behind a full `concurrencyLimiter` keeps its ack deadline renewed by the independent loop below instead of expiring while it waits.

**Lease renewal**, running on its own timer regardless of what the pump above is doing:

```mermaid
sequenceDiagram
    participant T as PeriodicTimer (5s)
    participant RL as RenewLeases
    participant L as leases dictionary
    participant API as SubscriberServiceApiClient

    loop every 5 seconds
        T->>RL: tick
        RL->>L: DueAckIds() - inspect every lease
        alt lease age >= MaxAutoLeaseRenewalDuration
            RL->>RL: log warning once, stop renewing this message
        else RenewAt <= now
            RL->>API: ModifyAckDeadline(ackId, LeaseExtensionSeconds)
            API-->>RL: success
            RL->>L: RenewAt = now + LeaseRenewalMargin (30s)
        else not yet due
            RL->>RL: skip until next tick
        end
    end
```

A lease that reaches the `MaxAutoLeaseRenewalDuration` cap is simply dropped from renewal, logged once; it is not force-completed, so Pub/Sub may redeliver it once the current deadline expires while the handler is still running.

Implemented in [pull request #24](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/24).

## Consequences

- `ChangeConcurrency` now has a real effect, and lease renewal now has an explicit, configurable cap, closing both gaps described in Context.
- The transport takes on responsibility for behavior `SubscriberClient` previously handled internally: flow control, lease renewal, and stream reconnect/backoff. This is materially more code for `SubscriptionPump` to own and test than delegating to `SubscriberClient.StartAsync`, mitigated by the coverage in `SubscriptionPumpTests.cs` and `MessageProcessorTests.cs`.
- Throughput is no longer bound by per-RPC round-trip latency: the service streams messages continuously up to the flow-control limit, so the pump's effective pull rate can reach `MaxConcurrency` instead of being capped by how fast a sequential request/response loop turns around. Confirmed working end-to-end against a real/emulated Pub/Sub service through manual testing; no throughput benchmark exists yet to quantify the improvement. Adding one is useful follow-up work.
- The pump does not need to "roll its own" pool of concurrent outstanding `Pull` requests to reach throughput, the pattern [Google's documentation calls error-prone and hard to maintain](https://docs.cloud.google.com/pubsub/docs/pull). A single stream with a flow-control setting does the equivalent job.
- A `StreamingPull` connection needs its own reconnect handling, which unary `Pull` would not have: the pump must distinguish Google's expected periodic stream closure from an actual failure. Covered by [`SubscriptionPumpTests.StreamEnding_ReconnectsImmediately`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub.Tests/SubscriptionPumpTests.cs#L81-L100).
- Testing the streaming receive path requires [hand-built fakes](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub.Tests/SubscriptionPumpTests.cs#L165-L223) (`FakeSubscriberServiceApiClient`, `FakeStreamingPullStream`) in `SubscriptionPumpTests.cs`, rather than a simple mocked unary call. The only overridable seam into `SubscriberServiceApiClient.StreamingPullStream` is `AsyncDuplexStreamingCall<TRequest,TResponse>`'s public constructor, since `AsyncResponseStream<T>`'s own constructor is internal; the fake supplies its own `IClientStreamWriter<T>`/`IAsyncStreamReader<T>` backed by `System.Threading.Channels.Channel<T>`. This is a one-time cost, already paid.

## Alternative approaches

### Keep `SubscriberClient` and work around its limitations

`SubscriberClient` could be restarted with new `SubscriberClient.Settings` on every `ChangeConcurrency` call, instead of moving to `SubscriberServiceApiClient`. This does not solve the lease-renewal gap: `SubscriberClient`'s `Reply.Ack`/`Nack` return model has no way to set or cap a per-message ack-deadline extension, and `SubscriberClient` exposes no hook to observe or limit its own auto-renewal. The limitation is structural, not a missing configuration setting, so no amount of external wrapping closes it, the same conclusion already reached in [client construction](2026-10-11-client-construction.md) for this transport's administration and ack-deadline needs.

### Keep unary Pull but run multiple concurrent pull loops

Once on `SubscriberServiceApiClient`, the pump could launch several concurrent unary `Pull` loops to keep enough requests outstanding to reach `MaxConcurrency`'s throughput, the same shape of workaround a transport bound by a per-call message cap (for example, a fixed limit on messages per receive call) uses to multiply parallel receive loops. Rejected because this is exactly the pattern [Google's documentation warns against](https://docs.cloud.google.com/pubsub/docs/pull) for Pub/Sub, and because it would leave the pump managing two coupled concurrency mechanisms (its own limiter and a separate pool of pull loops), where a single stream plus `MaxOutstandingMessages` already does the job.

### Move acknowledgment and lease renewal onto the stream

`StreamingPullRequest` exposes `AckIds`, `ModifyDeadlineAckIds`, and `ModifyDeadlineSeconds`, so completion and renewal could be sent as follow-up messages on the same stream used for receiving, instead of as separate unary RPCs. Rejected because a message's completion must still succeed even after the stream it arrived on has disconnected and been replaced by a reconnect; completion and renewal already run independently of any single stream's lifetime, in [`Complete`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L221-L248) and [`RenewDueLeases`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L301-L329). Coupling completion to a specific stream generation would require extra bookkeeping to redirect in-flight completions after a reconnect, which the existing unary-RPC design avoids entirely, and [Google's documentation](https://docs.cloud.google.com/pubsub/docs/pull) names the unary RPCs as the way to acknowledge and extend deadlines without carving out an exception for StreamingPull.
