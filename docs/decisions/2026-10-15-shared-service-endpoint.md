# Share one service endpoint between publisher and subscriber clients

## Context

`GooglePubSubTransportOptions.ServiceEndpoint` sets the network address every Google Cloud client the transport builds connects to. `PubSubClientFactory.ApplyCommonTransportSettings` applies it identically to all four client types: `PublisherServiceApiClient`, `SubscriberServiceApiClient` (administration), `PublisherClient`, and `SubscriberClient` (data plane). See the [connection model](../configuration.md#connection-model) for how these fit together. There is no separate setting for publish-side and subscribe-side connections.

Receiving now uses `SubscriberServiceApiClient` instead of `SubscriberClient`. See [Delay retries by setting the ack deadline of the received message](2026-10-15-delayed-retries-ack-deadline.md).

Pub/Sub offers both a global endpoint and per-region locational endpoints. A locational endpoint pins a client to a single region; see [Pub/Sub endpoints](https://cloud.google.com/pubsub/docs/reference/service_apis_overview#pubsub_endpoints) and the [list of locational endpoints](https://cloud.google.com/pubsub/docs/reference/service_apis_overview#list_of_locational_endpoints). The one Pub/Sub feature whose correctness depends on which endpoint a client uses is exactly-once delivery. Its guarantee only holds when the subscriber connects in the same region as the subscription, as recorded in [`2026-10-14-exactly-once-delivery.md`](2026-10-14-exactly-once-delivery.md). This transport does not support that feature. No client it builds has a correctness reason to prefer one region over another.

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

## Alternative approaches

### Expose separate service endpoints for publish and subscribe clients

This would add a second endpoint setting, applied only to `PublisherClient`/`PublisherServiceApiClient` or only to `SubscriberClient`/`SubscriberServiceApiClient`, and double the endpoint-related surface in `PubSubClientFactory`.

The only identified scenario where this would matter is a publisher and a subscriber in the same process reaching topics and subscriptions in different projects, behind different VPC Service Controls perimeters requiring different restricted endpoints. This is an uncommon topology. Even then, the distinction is which project's perimeter is being crossed, not which direction the client is sending in. Design for it only if a concrete need surfaces.
