# Receive via SubscriberServiceApiClient's StreamingPull

## Context

The receiver contract proposed for NServiceBus core in [Particular/NServiceBus#7997](https://github.com/Particular/NServiceBus/pull/7997) requires concurrency to be enforced once per receiver, not left to an opaque per-source default, and requires lease renewal to cover messages still waiting for a processing slot, not just messages already being processed. It also asks a transport to expose the renewal cap as a setting and to log when renewal stops or the cap is reached. When the stop token is not canceled, in-flight handlers must finish without their processing tokens being canceled. NSB's own [automatic rate-limiting recoverability feature](https://docs.particular.net/nservicebus/recoverability/#automatic-rate-limiting) (`OnConsecutiveFailures`) depends on the first of these: it calls `GooglePubSubMessageReceiver.ChangeConcurrency`, switching to processing one message at a time once consecutive failures cross a configured threshold and switching back once a message is processed successfully, and expects that change to take effect immediately. Azure Service Bus and Amazon SQS both let their own NSB transports bound how long they keep auto-extending a message's lock/visibility timeout ([`MaxAutoLockRenewalDuration`](https://docs.particular.net/transports/azure-service-bus/configuration), defaulting to 5 minutes, and [`MaxAutoMessageVisibilityRenewalDuration`](https://docs.particular.net/transports/sqs/configuration-options), also defaulting to 5 minutes); this transport needs an equivalent.

The high-level `SubscriberClient` in `Google.Cloud.PubSub.V1` 3.39.0 can be configured for concurrency and a renewal cap. [`SubscriberClient.Settings`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClient.Settings.cs#L29-L80) has `FlowControlSettings`, which sets the stream's `MaxOutstandingMessages` and limits concurrent handler calls within one client, and `MaxTotalAckExtension`, which caps how long the client extends a message's ack deadline, measured from receipt. Both are fixed when the client is built, so a concurrency change needs a new client. The client does not cover the rest of the contract:

- When `MaxTotalAckExtension` is reached, the client [stops extending the lease without logging it](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L690-L708). The handler receives only the `PubsubMessage`, without its ack ID or receipt time, so the transport cannot log the cap either.
- A handler returns `Reply.Ack` or `Reply.Nack`, and the client [sends a nack as a zero ack deadline](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L815-L820). The transport cannot complete a message with a non-zero ack deadline.
- [`StopAsync`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.cs#L216-L267) uses `MaxTotalAckExtension` as its default timeout. When the timeout expires, the client nacks the messages it still holds and cancels the handler token, even though NServiceBus did not cancel the stop token. When a graceful stop finishes, the client [cancels the handler token](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L262-L267) and stops sending acknowledgments, so a handler still running after its message reached the cap loses its acknowledgment.

`SubscriberServiceApiClient`, the lower-level client `PubSubClientFactory` already builds for topic and subscription administration (see [client construction](2026-10-11-client-construction.md)), exposes per-message `Acknowledge` and `ModifyAckDeadline` RPCs directly. A pump built on it knows each message's ack ID and receipt time. It can log when it stops renewing a lease, complete a message with any ack deadline, and decide when processing is canceled during a stop.

`SubscriberServiceApiClient` offers two ways to pull messages: its unary `Pull` RPC, and `StreamingPull`. A unary-`Pull` loop (one `Pull` call, wait for its response, process, issue the next) is bound by the round-trip latency of each RPC, not by `MaxConcurrency`: a concurrency slot can sit idle waiting on the next round trip rather than on message availability, so raising `MaxConcurrency` would not proportionally raise throughput.

Google's documentation addresses this directly. The [Pull a subscription](https://docs.cloud.google.com/pubsub/docs/pull) guide states: "To achieve high throughput and low latency with the Pull API, you must have multiple simultaneous outstanding requests... New requests are created when old requests receive a response," and that "[a]rchitecting such a solution is error-prone and hard to maintain." It recommends StreamingPull instead: "We recommend that you use the StreamingPull API for such use cases."

`SubscriberServiceApiClient.StreamingPull` exposes a long-lived, bidirectional gRPC stream: the client writes a single initial `StreamingPullRequest` (subscription, initial ack deadline, flow control) and then reads a continuous sequence of `StreamingPullResponse` message batches, without issuing further requests to keep messages flowing. `StreamingPullRequest` also carries `AckIds`, `ModifyDeadlineAckIds`, and `ModifyDeadlineSeconds` fields, letting acknowledgment and deadline extension travel over the same stream as an alternative to separate unary RPCs. The same guide states: "Use unary Acknowledge and ModifyAckDeadline RPCs when you receive messages using these APIs," without distinguishing Pull from StreamingPull.

It also explains why a stream needs reconnect handling at all: "The Pub/Sub servers recurrently close the connection after a time period to avoid a long-running sticky connection," and "the client library automatically reopens a StreamingPull connection." A pump built directly on `SubscriberServiceApiClient`, rather than on a client library's own `SubscriberClient`, has to take on that reopening itself, and must distinguish a clean close from an actual failure requiring backoff.

## Decision

Receive subscription messages through `SubscriberServiceApiClient`, pulling over a `StreamingPull` connection rather than unary `Pull`.

- `GooglePubSubMessageReceiver` owns a `SemaphoreSlim` sized from `PushRuntimeSettings.MaxConcurrency`, shared across every `SubscriptionPump` it creates, and replaces it (a `SemaphoreSlim`'s capacity cannot change in place) after `StopReceive` on every [`ChangeConcurrency`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageReceiver.cs#L143-L162) call, so the rate-limiting feature's concurrency change takes effect immediately.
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

- `ChangeConcurrency` changes the limit, lease renewal has a configurable cap, and the pump logs a warning when a message reaches the cap. A configured `SubscriberClient` would provide the first two, but not the warning.
- The pump can complete a message with a non-zero ack deadline, which `SubscriberClient` cannot do. `ProcessingOutcome` carries the deadline, and every nack currently uses zero.
- The pump does not detect an acknowledgment that arrives after the lease expired. On subscriptions without exactly-once delivery, Pub/Sub accepts a stale ack ID without an error (see [exactly-once delivery](2026-10-14-exactly-once-delivery.md)), so the contract's request to log completions that fail for that reason is not met. `SubscriberClient` has the same limitation.
- The transport owns flow control, lease renewal, and stream reconnect/backoff directly, rather than delegating to `SubscriberClient`'s internals. This is materially more code for `SubscriptionPump` to own and test than a `SubscriberClient.StartAsync` call would be, mitigated by the coverage in `SubscriptionPumpTests.cs` and `MessageProcessorTests.cs`.
- Throughput is no longer bound by per-RPC round-trip latency: the service streams messages continuously up to the flow-control limit, so the pump's effective pull rate can reach `MaxConcurrency` instead of being capped by how fast a sequential request/response loop turns around. Confirmed working end-to-end against a real/emulated Pub/Sub service through manual testing; no throughput benchmark exists yet to quantify the improvement. Adding one is useful follow-up work.
- The pump does not need to "roll its own" pool of concurrent outstanding `Pull` requests to reach throughput, the pattern [Google's documentation calls error-prone and hard to maintain](https://docs.cloud.google.com/pubsub/docs/pull). A single stream with a flow-control setting does the equivalent job.
- A `StreamingPull` connection needs its own reconnect handling, which unary `Pull` would not have: the pump must distinguish Google's expected periodic stream closure from an actual failure. Covered by [`SubscriptionPumpTests.StreamEnding_ReconnectsImmediately`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub.Tests/SubscriptionPumpTests.cs#L81-L100).
- Testing the streaming receive path requires [hand-built fakes](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub.Tests/SubscriptionPumpTests.cs#L165-L223) (`FakeSubscriberServiceApiClient`, `FakeStreamingPullStream`) in `SubscriptionPumpTests.cs`, rather than a simple mocked unary call. The only overridable seam into `SubscriberServiceApiClient.StreamingPullStream` is `AsyncDuplexStreamingCall<TRequest,TResponse>`'s public constructor, since `AsyncResponseStream<T>`'s own constructor is internal; the fake supplies its own `IClientStreamWriter<T>`/`IAsyncStreamReader<T>` backed by `System.Threading.Channels.Channel<T>`. This is a one-time cost, already paid.

## Alternative approaches

### Keep `SubscriberClient` and configure it

The receiver could build one `SubscriberClient` per subscription with `ClientCount = 1`, `FlowControlSettings.MaxOutstandingElementCount` set from `MaxConcurrency`, and `MaxTotalAckExtension` set from `MaxAutoLeaseRenewalDuration`. A `SemaphoreSlim` shared across the receiver, acquired in the handler callback before `OnMessage`, would enforce one limit across all subscriptions. Messages waiting on it would keep their leases, because the client [starts renewal when a batch is received](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L501-L507), before its own flow control releases them to the handler. `ChangeConcurrency` would stop every client and build new ones. The [public `SubscriberClientImpl` constructor](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.cs#L52) accepts existing `SubscriberServiceApiClient` instances, so a rebuild would not need new gRPC channels.

Rejected because of the gaps listed in Context. The client does not log or expose when a message reaches the renewal cap, and it cannot complete a message with a non-zero ack deadline, which [client construction](2026-10-11-client-construction.md) also records as a need. Its stop behavior could be worked around with a very long `StopAsync` timeout, a transport-owned cancellation token for `OnMessage`, and a flag that nacks messages still waiting for a slot. That is a similar amount of code to the pump and still leaves the other two gaps.

### Keep unary Pull but run multiple concurrent pull loops

`SubscriberServiceApiClient` also exposes unary `Pull`. Instead of one `StreamingPull` connection, the pump could launch several concurrent `Pull` loops to keep enough requests outstanding to reach `MaxConcurrency`'s throughput, the same shape of workaround a transport bound by a per-call message cap (for example, a fixed limit on messages per receive call) uses to multiply parallel receive loops. Rejected because this is exactly the pattern [Google's documentation warns against](https://docs.cloud.google.com/pubsub/docs/pull) for Pub/Sub, and because it would leave the pump managing two coupled concurrency mechanisms (its own limiter and a separate pool of pull loops), where a single stream plus `MaxOutstandingMessages` already does the job.

### Move acknowledgment and lease renewal onto the stream

`StreamingPullRequest` exposes `AckIds`, `ModifyDeadlineAckIds`, and `ModifyDeadlineSeconds`, so completion and renewal could be sent as follow-up messages on the same stream used for receiving, instead of as separate unary RPCs. Rejected because a message's completion must still succeed even after the stream it arrived on has disconnected and been replaced by a reconnect; completion and renewal already run independently of any single stream's lifetime, in [`Complete`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L221-L248) and [`RenewDueLeases`](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/blob/a83fd40d7005942397c0f41fd209cc924b75bbc1/src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L301-L329). Coupling completion to a specific stream generation would require extra bookkeeping to redirect in-flight completions after a reconnect, which the existing unary-RPC design avoids entirely, and [Google's documentation](https://docs.cloud.google.com/pubsub/docs/pull) names the unary RPCs as the way to acknowledge and extend deadlines without carving out an exception for StreamingPull.
