# Receive via SubscriberServiceApiClient's StreamingPull

## Context

NServiceBus core documents a [message receiver contract](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md) for transports. It includes these requirements:

- The receiver enforces [concurrency](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#concurrency) once per receiver, instead of relying on an opaque per-source default.
- [Lease renewal](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#long-running-handlers) covers messages still waiting for a processing slot as well as messages being processed.
- The transport exposes the renewal cap as a setting and logs when renewal stops or the cap is reached.
- When the stop token is not canceled, in-flight handlers finish without their processing tokens being canceled. See [stopping and cancellation](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#stopping-and-cancellation).
- A receiver with a separate native source for each event subscription starts, stops, and drains those sources correctly when [subscriptions](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#subscriptions) are added or removed while it runs.

The [automatic rate-limiting recoverability feature](https://docs.particular.net/nservicebus/recoverability/#automatic-rate-limiting) (`OnConsecutiveFailures`) depends on the first requirement. When consecutive failures cross a configured threshold, it calls `GooglePubSubMessageReceiver.ChangeConcurrency` to process one message at a time. It switches back after a message is processed successfully. The contract requires a lower limit to reduce concurrency eventually, and lets `ChangeConcurrency` return before in-flight invocations finish. See [changing concurrency](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#changing-concurrency).

The Azure Service Bus and Amazon SQS transports both cap how long they keep extending a message's lock or visibility timeout: [`MaxAutoLockRenewalDuration`](https://docs.particular.net/transports/azure-service-bus/configuration) and [`MaxAutoMessageVisibilityRenewalDuration`](https://docs.particular.net/transports/sqs/configuration-options), both defaulting to 5 minutes. This transport needs an equivalent.

The high-level `SubscriberClient` in `Google.Cloud.PubSub.V1` 3.39.0 can be configured for concurrency and a renewal cap. [`SubscriberClient.Settings`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClient.Settings.cs#L29-L80) has `FlowControlSettings`, which sets the stream's `MaxOutstandingMessages` and limits concurrent handler calls within one client. It also has `MaxTotalAckExtension`, which caps how long the client extends a message's ack deadline, measured from receipt. Both are fixed when the client is built, so a concurrency change needs a new client. The client does not cover the rest of the contract:

- When `MaxTotalAckExtension` is reached, the client [stops extending the lease without logging it](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L690-L708). The handler receives only the `PubsubMessage`, without its ack ID or receipt time, so the transport cannot log the cap either.
- A handler returns `Reply.Ack` or `Reply.Nack`, and the client [sends a nack as a zero ack deadline](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L815-L820). The transport cannot complete a message with a non-zero ack deadline.
- [`StopAsync`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.cs#L216-L267) uses `MaxTotalAckExtension` as its default timeout. When the timeout expires, the client nacks the messages it still holds and cancels the handler token, even though NServiceBus did not cancel the stop token. When a graceful stop finishes, the client [cancels the handler token](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L262-L267) and stops sending acknowledgments, so a handler still running after its message reached the cap loses its acknowledgment.

`PubSubClientFactory` already builds the lower-level `SubscriberServiceApiClient` for topic and subscription administration (see [client construction](2026-10-11-client-construction.md)). It exposes the per-message `Acknowledge` and `ModifyAckDeadline` RPCs directly. A pump built on it knows each message's ack ID and receipt time. It can log when it stops renewing a lease, complete a message with any ack deadline, and decide when processing is canceled during a stop.

`SubscriberServiceApiClient` offers two ways to pull messages: the unary `Pull` RPC and `StreamingPull`. A unary `Pull` loop issues one `Pull` call, waits for the response, processes it, and issues the next. The round-trip latency of each call bounds its throughput. A concurrency slot can sit idle while the loop waits for the next response, so raising `MaxConcurrency` would not raise throughput proportionally.

Google's [Pull a subscription](https://docs.cloud.google.com/pubsub/docs/pull) guide states: "To achieve high throughput and low latency with the Pull API, you must have multiple simultaneous outstanding requests... New requests are created when old requests receive a response," and that "[a]rchitecting such a solution is error-prone and hard to maintain." It recommends StreamingPull instead: "We recommend that you use the StreamingPull API for such use cases."

`SubscriberServiceApiClient.StreamingPull` opens a long-lived, bidirectional gRPC stream. The client writes one initial `StreamingPullRequest` with the subscription, initial ack deadline, and flow control. It then reads a continuous sequence of `StreamingPullResponse` message batches. `StreamingPullRequest` also has `AckIds`, `ModifyDeadlineAckIds`, and `ModifyDeadlineSeconds` fields, so acknowledgment and deadline extension can travel over the stream instead of as separate unary RPCs. The same guide states: "Use unary Acknowledge and ModifyAckDeadline RPCs when you receive messages using these APIs," and does not distinguish Pull from StreamingPull.

The guide also states that "The Pub/Sub servers recurrently close the connection after a time period to avoid a long-running sticky connection," and that "the client library automatically reopens a StreamingPull connection." A pump built directly on `SubscriberServiceApiClient` must reopen the stream itself, and must distinguish this periodic close from a failure that requires backoff.

The periodic close is not necessarily a clean end of the response stream. The [`StreamingPull` RPC reference](https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1#google.pubsub.v1.Subscriber.StreamingPull) states: "The server may close the stream with status `UNAVAILABLE` to reassign server-side resources," and that the client should then re-establish the stream. Google's high-level `SubscriberClient` treats that status after a healthy period as success, and resets its retry state on every response it receives, not on a specific close status; see [`RecordFailureAndCheckForRetry`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L1353-L1360). A pump that resets backoff only on a clean end, and treats every exception as a failure, backs off and logs a warning on every periodic close once the connection has been open a while - exactly like a real failure, including when nothing is wrong. GAX also gives `StreamingPull` a default call expiration of 1,800 seconds, a client-library default with no equivalent in the RPC reference above; see [`StreamingPullSettings`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberServiceApiClient.g.cs#L241-L242). A call that reaches it ends with `DEADLINE_EXCEEDED`.

Google's `SubscriberClient` 3.40.0 also keeps each stream active. Its initial request sets `ProtocolVersion = 1`, and it writes an empty `StreamingPullRequest` every 30 seconds (`KeepAliveMonitor` and `HandleStreamPing` in `SubscriberClientImpl`). The RPC reference describes `ProtocolVersion` only as "the protocol version used by the client" and does not say what version 1 changes.

Two 40-minute runs on 2026-11-24 measured idle subscriptions against Pub/Sub from one workstation. Each run opened three streams side by side on subscriptions that received no messages:

- Without keepalives, all 45 streams ended with `UNAVAILABLE` ("The service was unable to fulfill your request") after 62 to 120 seconds, 90 on average. None received a response.
- With an empty request every 30 seconds, each stream stayed open about 29 minutes, then ended with `UNAVAILABLE` ("The StreamingPull stream closed for an expected reason and should be recreated"). That is before the 1,800-second call expiration.
- With `ProtocolVersion = 1` as well, the service answered every keepalive with a response that carried no messages, 57 responses in 29 minutes. Without it, keepalives received no response.

No stream ended cleanly. Pub/Sub's periodic close arrives as an exception.

## Decision

Receive subscription messages through `SubscriberServiceApiClient`, pulling over a `StreamingPull` connection instead of unary `Pull`.

- `GooglePubSubMessageReceiver` owns a `SemaphoreSlim` sized from `PushRuntimeSettings.MaxConcurrency` and shares it with every `SubscriptionPump` it creates. A `SemaphoreSlim`'s capacity cannot change in place, so every [`ChangeConcurrency`](../../src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageReceiver.cs) call replaces it once `StopReceive` has stopped every pump that uses the old one. The rate-limiting feature's concurrency change takes effect immediately.
- [`SubscriptionPump`](../../src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs) runs its own lease-renewal loop. It extends each in-flight message's ack deadline. A message waiting for a concurrency slot is renewed until its handler starts. Once the handler has run for [`GooglePubSubTransportOptions.MaxAutoLeaseRenewalDuration`](../../src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportOptions.cs), the pump logs a warning and stops renewing that message. The default is 60 minutes, the hour that Pub/Sub's client libraries [extend to by default](https://docs.cloud.google.com/pubsub/docs/lease-management).
- On start and after every reconnect, the pump opens one `StreamingPull` stream and writes a single initial `StreamingPullRequest`. The request carries the subscription name, the initial ack deadline (`StreamAckDeadlineSeconds`), a `ClientId` that stays the same across reconnects of the same pump, flow control (`MaxOutstandingMessages` of ten times `maxConcurrency` and `MaxOutstandingBytes` of 100,000,000), and `ProtocolVersion = 1`. Flow control caps how far the service prefetches ahead of the pump's `MaxConcurrency`, so the pump does not throttle the pull itself. The limit is above `MaxConcurrency` because a message in a [delayed retry](2026-10-15-delayed-retries-ack-deadline.md) still counts toward it.
- While the stream is open, the pump writes an empty `StreamingPullRequest` every 30 seconds, as `SubscriberClient` does. The service answers each one, so an idle subscription's stream stays open until Pub/Sub recycles it, and the first answer makes it healthy (see below) within 30 seconds. A keepalive that fails to send is logged at `Debug`; reading the response stream reports the failure.
- The pump reads messages with `await foreach` over `stream.GetResponseStream()`. It tracks a message's lease from the moment it reads the message, before the message waits for a concurrency slot, so a message queued for a slot still has its ack deadline renewed. When the pump stops, it never passes a message still waiting for a slot to `OnMessage`. It nacks the message with a zero ack deadline so Pub/Sub can redeliver it right away.
- `Complete` and `RenewDueLeases` use the unary `Acknowledge` and `ModifyAckDeadline` RPCs instead of the stream's `AckIds` and `ModifyDeadlineAckIds` fields.
- A reconnect loop handles the end of the response stream. A stream is healthy once it delivers at least one response, a keepalive response included. Time open does not count, because it includes time spent connecting: `SocketsHttpHandler` has no connect timeout by default, so on Linux a connection to an unreachable address fails after about 127 seconds of SYN retries. When a healthy stream ends, cleanly or with an exception, the pump resets backoff to zero and reconnects immediately, as the expected periodic close; an exception is logged at `Information`, not `Warning`. A stream that ends before it becomes healthy, cleanly or with an exception, backs off exponentially, up to 30 seconds, and logs a warning.
- The pump treats a stream that delivers nothing for the keepalive interval plus 15 seconds (45 seconds by default) as dead. The 15 seconds match how long `SubscriberClient` waits for a keepalive response. The timer starts when the initial request is written, so time spent connecting does not count, and restarts on every response. When it expires, the pump cancels the stream, logs a warning, and backs off, even if the stream was healthy before it went silent. Without this, a connection dropped without a reset, for example by a NAT gateway, leaves `await foreach` waiting until the call fails or expires, up to 30 minutes later, while keepalive writes still succeed into the send buffer.
- `PubSubClientFactory` sets the `StreamingPull` call's expiration explicitly, matching the client library's current default of 1,800 seconds, so a future library change to that default cannot shorten a stream's life unnoticed. In the measurements above, Pub/Sub recycled streams before this expiration.
- A reconnect attempt that ends without the stream becoming healthy, or that goes silent, arms a circuit breaker; any other healthy stream disarms it. Once it has stayed armed for `CriticalErrorThreshold` (2 minutes, not tied to any measured incident), the pump raises a critical error through the same `criticalErrorAction` `MessageProcessor` already uses, at most once per outage. Without this, a subscription an endpoint cannot reach keeps retrying forever with only a periodic warning, and the endpoint looks up while receiving nothing.
- `NotFound`, `PermissionDenied`, and `FailedPrecondition` - a deleted subscription, a missing permission, or a push subscription that cannot serve `StreamingPull` at all - log at `Error` instead of `Warning`. Retrying does not fix any of these; the circuit breaker above still applies the same way; this only changes how loudly each attempt is logged.

Concurrency gating and lease renewal run independently against the same `leases` dictionary. The two diagrams below show each one separately.

### Concurrency gating for one message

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
    Note over RS: RunStream reads the next response<br/>without waiting for WaitForSlotAndProcess
    WS->>CL: WaitAsync(pullCancellation.Token)
    alt slot acquired
        CL-->>WS: slot granted
        WS->>PM: process(message)
        PM->>MP: Process(message)
        MP-->>PM: outcome (Ack, Nack, or delayed retry)
        PM->>API: Acknowledge or ModifyAckDeadline
        PM->>L: remove lease
        PM->>CL: Release()
    else pump stopping (pullCancellation canceled)
        CL-->>WS: OperationCanceledException
        WS->>API: ModifyAckDeadline(ackId, 0)
        WS->>L: remove lease
    end
```

### Lease renewal

The renewal loop runs on its own timer, independently of the processing above.

```mermaid
sequenceDiagram
    participant T as PeriodicTimer (5s)
    participant RL as RenewLeases
    participant L as leases dictionary
    participant API as SubscriberServiceApiClient

    loop every 5 seconds
        T->>RL: tick
        RL->>L: DueAckIds(): inspect every lease
        alt handler running for >= MaxAutoLeaseRenewalDuration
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

The pump does not complete a message that reaches the `MaxAutoLeaseRenewalDuration` cap. It stops renewing the lease and logs a warning once, so Pub/Sub may redeliver the message after the current deadline expires, even while the handler is still running.

Implemented in [pull request #24](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/24). Stream health, keepalives, and the critical error were added in [pull request #64](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/64). Response-only health and silent-stream detection were added in [pull request #66](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/66).

## Consequences

- `ChangeConcurrency` changes the limit, lease renewal has a configurable cap, and the pump logs a warning when a message reaches the cap. A configured `SubscriberClient` would provide the first two, but not the warning.
- The pump can complete a message with a non-zero ack deadline, which `SubscriberClient` cannot do. `ProcessingOutcome` carries the deadline. A nack uses zero, and a [delayed retry](2026-10-15-delayed-retries-ack-deadline.md) uses the requested delay.
- The pump does not detect an acknowledgment that arrives after the lease expired. On subscriptions without exactly-once delivery, Pub/Sub accepts a stale ack ID without an error (see [exactly-once delivery](2026-10-14-exactly-once-delivery.md)). The pump therefore does not meet the contract's request to log completions that fail for that reason; see [long-running handlers](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md#long-running-handlers). `SubscriberClient` has the same limitation.
- When an `Acknowledge` RPC fails, the pump logs a warning and records the subscription and message ID in an LRU cache of 1,000 entries, as the SQS, RabbitMQ, and Azure Service Bus transports do. When Pub/Sub redelivers that message, the processor acknowledges it without running the pipeline again. The contract allows this mitigation and does not require it. This covers RPC failures only, not the stale ack IDs described above.
- The transport owns flow control, lease renewal, and stream reconnect and backoff instead of delegating them to `SubscriberClient`. `SubscriptionPump` is materially more code to maintain and test than a `SubscriberClient.StartAsync` call. `SubscriptionPumpTests.cs` and `MessageProcessorTests.cs` cover it.
- The round-trip latency of individual RPCs does not bound throughput. The service streams messages continuously up to the flow-control limit, so the pump can keep `MaxConcurrency` handlers busy. Manual testing against Pub/Sub confirmed that messages are received, processed, and acknowledged end to end. No throughput benchmark quantifies the difference from unary `Pull` yet; adding one is follow-up work.
- The pump must distinguish Google's periodic stream close from a failure, which unary `Pull` does not require. [`SubscriptionPumpTests.StreamEndingAfterResponse_ReconnectsImmediately`](../../src/NServiceBus.Transport.GooglePubSub.Tests/SubscriptionPumpTests.cs) and `StreamEndingWithoutResponse_BacksOffAndLogsWarning` cover a clean end; `HealthyStream_EndsWithException_ReconnectsImmediatelyAndLogsInformation` and `UnhealthyStream_FailsWithoutDeliveringAnything_BacksOffAndLogsWarning` cover an end by exception, with and without a response. `SlowFailingConnectionAttempt_CountsAsFailure` covers a slow connection attempt that fails. `OpenStream_SendsEmptyKeepAliveRequests` and `KeepAliveReply_MakesStreamHealthy` cover keepalives. `SilentStream_IsClosedAfterSilenceTimeout_BacksOffAndLogsWarning` and `SilentStreams_PersistPastThreshold_RaiseCriticalError` cover a stream that goes silent.
- The pump depends on the service answering keepalives when `ProtocolVersion = 1`. The measurements above and `SubscriberClient` show this behavior, but the RPC reference does not document it. If the service stops answering, every idle stream goes silent after 45 seconds. The pump then reconnects with a warning each time and raises the critical error after about 2 minutes, so the failure is visible rather than silent. `SubscriberClient` would treat those streams as dead in the same way.
- Tests of the streaming receive path use hand-built fakes in [`SubscriptionPumpTests.cs`](../../src/NServiceBus.Transport.GooglePubSub.Tests/SubscriptionPumpTests.cs), `FakeSubscriberServiceApiClient` and `FakeStreamingPullStream`, instead of a mocked unary call. The only overridable seam into `SubscriberServiceApiClient.StreamingPullStream` is the public constructor of `AsyncDuplexStreamingCall<TRequest,TResponse>`, because the constructor of `AsyncResponseStream<T>` is internal. The fake supplies its own `IClientStreamWriter<T>` and `IAsyncStreamReader<T>`, backed by `System.Threading.Channels.Channel<T>`.

## Alternative approaches

### Keep `SubscriberClient` and configure it

The receiver could build one `SubscriberClient` per subscription with `ClientCount = 1`, `FlowControlSettings.MaxOutstandingElementCount` set from `MaxConcurrency`, and `MaxTotalAckExtension` set from `MaxAutoLeaseRenewalDuration`. A `SemaphoreSlim` shared across the receiver, acquired in the handler callback before `OnMessage`, would enforce one limit across all subscriptions. Messages waiting on it would keep their leases, because the client [starts renewal when a batch is received](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L501-L507), before its own flow control releases them to the handler. `ChangeConcurrency` would stop every client and build new ones. The [public `SubscriberClientImpl` constructor](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.39.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.cs#L52) accepts existing `SubscriberServiceApiClient` instances, so a rebuild would not need new gRPC channels.

Rejected because of the gaps listed in Context. The client does not log or expose when a message reaches the renewal cap, and it cannot complete a message with a non-zero ack deadline. Its stop behavior could be worked around with a very long `StopAsync` timeout, a transport-owned cancellation token for `OnMessage`, and a flag that nacks messages still waiting for a slot. That is a similar amount of code to the pump and still leaves the other two gaps.

### Keep unary Pull and run multiple concurrent pull loops

`SubscriberServiceApiClient` also exposes unary `Pull`. The pump could run several concurrent `Pull` loops to keep enough requests outstanding for `MaxConcurrency`. The Amazon SQS transport uses parallel receive loops in the same way to work around its per-call message limit. Rejected because [Google's documentation](https://docs.cloud.google.com/pubsub/docs/pull) calls this pattern error-prone and hard to maintain. The pump would also manage two coupled concurrency mechanisms, its own limiter and a pool of pull loops, where one stream with `MaxOutstandingMessages` is enough.

### Rely on the health threshold without keepalives

The pump could leave idle streams alone and treat a stream that stayed open 60 seconds as healthy. Rejected because the measured idle streams closed after as little as 62 seconds, so a stream ending under 60 seconds would back off, log a warning, and count toward the critical error on a working subscription. It would also reconnect an idle subscription about every 90 seconds and log each reconnect. Time open also includes time spent connecting, so a connection attempt that hangs for about 127 seconds before it fails would count as healthy, and an unreachable subscription would never raise the critical error. The same applies to a time threshold kept as a fallback alongside keepalives.

### Move acknowledgment and lease renewal onto the stream

`StreamingPullRequest` has `AckIds`, `ModifyDeadlineAckIds`, and `ModifyDeadlineSeconds`, so completion and renewal could be sent as follow-up requests on the receiving stream instead of as separate unary RPCs. Rejected because a message's completion must succeed even after the stream it arrived on has disconnected and been replaced. `Complete` and `RenewDueLeases` in [`SubscriptionPump`](../../src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs) run independently of any one stream. Tying completion to a stream would need bookkeeping to redirect in-flight completions after a reconnect. [Google's documentation](https://docs.cloud.google.com/pubsub/docs/pull) also names the unary RPCs as the way to acknowledge and extend deadlines, with no exception for StreamingPull.
