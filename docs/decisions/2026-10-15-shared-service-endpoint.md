# Share one service endpoint between publisher and subscriber clients

## Context

`GooglePubSubTransportOptions.ServiceEndpoint` sets the network address every Google Cloud client the transport builds connects to. `PubSubClientFactory.ApplyCommonTransportSettings` applies it to `PublisherServiceApiClient` for topic administration, `SubscriberServiceApiClient` for subscription administration and receiving, and `PublisherClient` for publishing. See the [connection model](../configuration.md#connection-model) for how these fit together. There is no separate setting for publish-side and subscribe-side connections.

The [StreamingPull decision](2026-10-20-streaming-pull.md) explains why receiving uses `SubscriberServiceApiClient` instead of the high-level `SubscriberClient`.

Pub/Sub offers both a global endpoint and per-region locational endpoints. A locational endpoint pins a client to a single region; see [Pub/Sub endpoints](https://cloud.google.com/pubsub/docs/reference/service_apis_overview#pubsub_endpoints) and the [list of locational endpoints](https://cloud.google.com/pubsub/docs/reference/service_apis_overview#list_of_locational_endpoints). The one Pub/Sub feature whose correctness depends on which endpoint a client uses is exactly-once delivery. Its guarantee only holds when the subscriber connects in the same region as the subscription, as recorded in [`2026-10-14-exactly-once-delivery.md`](2026-10-14-exactly-once-delivery.md). This transport does not support that feature. No client it builds has a correctness reason to prefer one region over another.

Topic/subscription creation, specifically, is slow enough to be worth measuring. `PublisherServiceApiClient.CreateTopicAsync` against the global endpoint averaged 5.5 s over 6 runs (range 4.2-6.4 s) from one fixed network location; against the `us-central1` locational endpoint from the same location, it averaged 2.1 s (range 1.5-2.5 s), with no overlap between the two ranges. Forcing a single attempt (disabling GAX's default up-to-5-attempt retry) still took several seconds and succeeded, so this is genuine per-call latency, not retries. `PublisherClient.PublishAsync` against the same global-endpoint client, on an already-existing topic, took 200-350 ms - the data plane is not where this cost comes from. Even the faster, regionally-matched case from that fixed location is still roughly two orders of magnitude slower than the control-plane calls of some other brokers; picking a region reduces this cost, it does not eliminate the gap.

That clean result does not carry over to this repository's CI. [Google's docs](https://cloud.google.com/pubsub/docs/reference/service_apis_overview#pubsub_endpoints) note that a client outside Google Cloud using the global endpoint is routed to "a nearby available region, which may not be the closest one," which motivated trying a locational endpoint for CI specifically - but GitHub-hosted runners are not pinned to one location. Two consecutive CI runs reported (via an IP-geolocation lookup from inside the job) the Linux runner in Boydton, VA and then Phoenix, AZ, and the Windows runner in Phoenix, AZ and then San Antonio, TX - four different cities across two runs. Timing `CreateTopicAsync` against six candidate endpoints (global, `us-central1`, `us-west4`, `us-east4`, `us-west2`, `us-east1`) from those actual runners showed no reliable winner: on the run analyzed, every candidate's result for a given OS fell within a few hundred milliseconds of the others, well inside the variance between two calls to the *same* endpoint (one candidate ranged from 1.4 s to 3.0 s across just two calls), and the global endpoint performed as well as any specific region tried. A runner location that changes every run rules out picking one region that stays correct; see the rejected alternative below.

Publisher and subscriber clients in this transport always run inside the same NServiceBus endpoint process, at the same physical location, reachable over the same network path. A publisher and a subscriber belonging to different NServiceBus endpoints would each construct their own `GooglePubSubTransportOptions`, potentially pointing at different projects or networks, and are unaffected by this decision.

## Decision

Keep `ServiceEndpoint` as a single transport-wide setting applied to every client the transport builds. Do not add separate settings for publish-side and subscribe-side connections.

Reasons:

- The only Pub/Sub feature that depends on connecting to a specific region, exactly-once delivery, is not supported by this transport. Without it, choosing an endpoint is a latency and network-topology concern, not a correctness one. That concern applies identically to publishing and subscribing.
- Publisher and subscriber clients in one endpoint process share a physical location and network path. A locational endpoint chosen for latency would be the same choice for both. There is no scenario within one process where they would need to differ.
- Neither Azure Service Bus nor Amazon SQS split connection configuration by direction. Both configure a single connection for the whole transport, covering sending and receiving alike.

## Consequences

- Applications needing different regions, or different VPC Service Controls perimeters, for publishing versus subscribing would need separate NServiceBus endpoints, each with its own `GooglePubSubTransportOptions`, rather than one endpoint configured with two service endpoints.
- `PubSubClientFactory.ApplyCommonTransportSettings` stays the single place that applies `ServiceEndpoint`, keeping administration and data-plane client construction consistent, as described in the [client-construction decision](2026-10-11-client-construction.md).
- If this transport later supports exactly-once delivery, or Google introduces another endpoint-dependent feature, this decision should be revisited together with that work.
- `NServiceBus.Transport.GooglePubSub.AcceptanceTests` and `NServiceBus.Transport.GooglePubSub.TransportTests` leave `ServiceEndpoint` unset, the same as the transport's own default. A locational endpoint was tried for CI specifically and reverted; see the rejected alternative below.

## Alternative approaches

### Expose separate service endpoints for publish and subscribe clients

This would add a second endpoint setting, applied only to `PublisherClient`/`PublisherServiceApiClient` or only to `SubscriberServiceApiClient`, and double the endpoint-related surface in `PubSubClientFactory`.

The only identified scenario where this would matter is a publisher and a subscriber in the same process reaching topics and subscriptions in different projects, behind different VPC Service Controls perimeters requiring different restricted endpoints. This is an uncommon topology. Even then, the distinction is which project's perimeter is being crossed, not which direction the client is sending in. Design for it only if a concrete need surfaces.

### Pin a locational endpoint for the CI test projects

Tried, then reverted. `ServiceEndpoint` was set to `us-central1-pubsub.googleapis.com` in both `AcceptanceTests` and `TransportTests`, based on the single-location measurement above. Checking where CI itself actually runs (an IP-geolocation lookup added temporarily to `ci.yml`) found the premise did not hold: the Windows and Linux runners each landed in a different US city across two consecutive runs, and a follow-up timing comparison against six candidate endpoints, run from those actual runners, found no region that reliably beat the global endpoint - every candidate's result fell within noise of the others. A runner location that is not stable from one run to the next cannot be served by one hardcoded region; there is no value that stays correct. Revisit only if GitHub-hosted runners come to support pinning a run to a specific location, or if self-hosted runners with a known, fixed location are used instead.
