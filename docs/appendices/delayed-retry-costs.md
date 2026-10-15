# Delayed retry allocation and cost measurements

No-copy retries avoid publishing the message body again, but still receive the full body on redelivery. Publisher batching affects the number of RPCs saved.

This appendix supports the [delayed retries decision](../decisions/2026-10-15-delayed-retries-ack-deadline.md). Measurements were taken against real Google Cloud Pub/Sub on October 15, 2026, not the emulator. The experiment's temporary topic and subscription were deleted after the run.

## Method

The experiment used .NET SDK 10.0.401, runtime 10.0.12, and `Google.Cloud.PubSub.V1` 3.39.0. It compared SDK operations, not full NServiceBus endpoints.

Each strategy processed three rounds of eight retries for each body size: 1 KiB, 64 KiB, and 1 MiB. Strategy order alternated between rounds. Both paths were warmed before measurement, for 144 measured retries in total.

The subscription used a 60-second normal ack deadline. Topic retention and retention of acknowledged messages were disabled. Initial publishing and receipt were setup work, excluded from measurements.

For the no-copy path:

1. Call `ModifyAckDeadline(2 seconds)` once per received message.
2. Pull the redelivered messages.
3. Acknowledge each message.

For the copy path:

1. Construct a new `PubsubMessage` using `ByteString.CopyFrom(body.Span)`, map the attributes, and add retry headers.
2. Publish through `PublisherClient` with default batching.
3. Acknowledge each original message.
4. Pull the copies and acknowledge each one.

The copy path does not implement delayed scheduling. It measures republishing overhead and provides a lower bound for a complete delayed-copy implementation.

The experiment checked that no-copy redeliveries preserved their Pub/Sub message IDs, copies received new IDs, and bodies retained their expected size.

### Allocation measurement

`GC.GetTotalAllocatedBytes(true)` measured process-wide managed allocations separately for scheduling and for receipt with final acknowledgment. This includes instrumentation and background SDK activity. It does not measure retained memory or process memory usage.

Common NServiceBus recoverability work and the transport's no-copy retry-state bookkeeping were excluded. These small-sample results are indicative, not a full-endpoint benchmark or a guarantee for another runtime.

### Network measurement

A gRPC interceptor counted actual RPC attempts and calculated protobuf request and response sizes. GAX retries, if any, count as separate attempts. Application method calls were not used as a proxy for RPC counts.

These sizes exclude HTTP/2 framing, TLS, TCP, and connection establishment. They are not packet-capture results or billable-byte measurements.

## Allocation results

The table shows median bytes allocated per retry over three rounds. Total is the median of each round's combined scheduling and receipt allocations, not the sum of separate medians.

| Body | No-copy scheduling | Copy scheduling | Scheduling reduction | No-copy total | Copy total |
|---|---:|---:|---:|---:|---:|
| 1 KiB | 20,877 B | 25,563 B | 18.3% | 43,006 B | 48,513 B |
| 64 KiB | 17,312 B | 152,521 B | 88.6% | 107,554 B | 341,087 B |
| 1 MiB | 17,155 B | 2,154,294 B | 99.2% | 2,691,478 B | 5,363,006 B |

Both paths allocate to receive the full body again. Including receipt and final acknowledgment, observed reductions were approximately 11%, 68%, and 50%.

## RPC and protobuf-byte results

Scheduling RPCs per eight retries:

| Body | No-copy | Copy |
|---|---|---|
| 1 KiB | 8 `ModifyAckDeadline` | 1 `Publish` + 8 `Acknowledge` |
| 64 KiB | 8 `ModifyAckDeadline` | 1 `Publish` + 8 `Acknowledge` |
| 1 MiB | 8 `ModifyAckDeadline` | 8 `Publish` + 8 `Acknowledge` |

Each round also needed eight final `Acknowledge` calls and one or two `Pull` calls. Empty or partial pull responses varied between rounds.

The SDK batched the eight small copies into one publish RPC. No-copy scheduling therefore saved one RPC per batch for those bodies, compared with eight for the 1 MiB bodies.

Median scheduling request protobuf bytes per retry:

| Body | No-copy | Copy |
|---|---:|---:|
| 1 KiB | 304 B | 1,688 B |
| 64 KiB | 305 B | 66,203 B |
| 1 MiB | 305 B | 1,049,315 B |

Median total protobuf bytes per retry, including scheduling, redelivery, and final acknowledgment:

| Body | No-copy | Copy |
|---|---:|---:|
| 1 KiB | 2,148 B | 3,648 B |
| 64 KiB | 66,664 B | 132,676 B |
| 1 MiB | 1,049,716 B | 2,098,827 B |

## Theoretical throughput cost

[Pub/Sub pricing](https://cloud.google.com/pubsub/pricing), checked on October 15, 2026, charges $40/TiB for Basic publish and subscribe throughput. The first 10 GiB per billing account per calendar month is free.

Pricing is byte-based, not a fee per acknowledgment or deadline RPC. Message volume includes the body, attribute keys and values, timestamp, message ID, and optional fields. A 1,000-byte minimum applies per request; batching can amortize it.

For one subscription and equal billable message volume `B`, ignoring the copy's additional retry headers:

- No-copy retry: `B` of subscriber delivery.
- Copy retry: `B` published plus `B` delivered to the subscriber.
- Saving for `N` retries above the free allowance: `N × B ÷ 2^40 × $40`.

The following estimates use total billable message volume, not body size alone:

| Billable volume per message | No-copy cost per million retries | Copy cost per million retries | Saving |
|---|---:|---:|---:|
| 1 KiB | $0.0373 | $0.0745 | $0.0373 |
| 64 KiB | $2.3842 | $4.7684 | $2.3842 |
| 1 MiB | $38.1470 | $76.2939 | $38.1470 |

This saves approximately 50% of incremental retry throughput cost, not 50% of the entire message lifecycle. Including the shared original publish and receipt, one retry costs `3B` with no-copy and `4B` with a copy: a 25% reduction. With `D` retries, the volumes are `(2 + D)B` and `(2 + 2D)B`. Three retries save 37.5% under these assumptions.

The model excludes network data-transfer charges, storage, additional subscribers, and any relay or database scheduler. Actual savings can be zero while usage remains within the free allowance.

Backlog older than one day can incur storage charges without topic retention or retained acknowledgments. No-copy retains the original publish time; republishing gives the copy a new publish time. These storage differences are not included in the estimates.
