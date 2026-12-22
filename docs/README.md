# Engineering context

## About this repository

NServiceBus.Transport.GooglePubSub is the NServiceBus transport for Google Cloud Pub/Sub. It produces the `NServiceBus.Transport.GooglePubSub` NuGet package.

- `src/` — the `NServiceBus.Transport.GooglePubSub.slnx` solution, with the transport and its tests
- `docs/` — engineering context and architecture decision records

## Start here

- [README.md](../README.md) — how to build, run, and test locally
- [Set up Google Cloud for CI](ci-setup.md) — how to create the Google Cloud project resources and GitHub Actions variables the CI workflow needs
- [Contributing](https://docs.particular.net/platform/contributing) — contribution process
- [Google Cloud Pub/Sub documentation](https://cloud.google.com/pubsub/docs) — the messaging service this transport targets, including delivery guarantees, subscription types, retry policies, and dead-lettering

## Architecture and design

These pages describe the current design. History stays in Git and pull requests.

- [Topology](topology.md) — how queues and events map to topics and subscriptions, which of them the installer creates, and how to set up a dead-letter topic and when the transport warns about its policy
- [Transport configuration](configuration.md) — which settings support configuration binding, when the transport captures them, how the transport applies and logs `EmulatorDetection`, and which subscription retention it requires
- [Logging](logging.md) — where the transport gets its logger
- [Message headers](message-headers.md) — how headers map to Pub/Sub attributes, how headers that exceed attribute limits travel in the body, when the receiver sets `NServiceBus.ContentType` from a `content-type` attribute, and why headers with empty or null values are lost
- [Construct and configure Google Cloud clients](decisions/2026-10-11-client-construction.md) — why the transport owns client construction, credential resolution, and project selection
- [Exactly-once delivery](decisions/2026-10-14-exactly-once-delivery.md) — why the transport does not expose Pub/Sub's exactly-once delivery setting
- [Share one service endpoint between publisher and subscriber clients](decisions/2026-10-15-shared-service-endpoint.md) — why `ServiceEndpoint` is a single transport-wide setting rather than one per direction
- [Receive via SubscriberServiceApiClient's StreamingPull](decisions/2026-10-20-streaming-pull.md) — why receiving is built on the lower-level client and a `StreamingPull` connection, not `SubscriberClient` or unary `Pull`
- [Carry headers that exceed Pub/Sub attribute limits in the message body](decisions/2026-10-31-header-overflow.md) — why headers that do not fit as attributes travel in the body instead of being shortened, always wrapped, or made optional
- [Delay retries by setting the ack deadline of the received message](decisions/2026-10-15-delayed-retries-ack-deadline.md) — why delayed retries are limited to 600 seconds, how they guard against subscription retention expiry, why the stream's flow-control limit is ten times the concurrency limit, and why delayed sends and saga timeouts throw
- [Enforce TimeToBeReceived against each message's own publish time](decisions/2026-10-30-time-to-be-received.md) — how the transport enforces `TimeToBeReceived` without Pub/Sub's native support for it, and how it corrects for clock skew between the receiving machine and Pub/Sub's server clock
- [Create event topics at the first publish and during installation](decisions/2026-11-20-event-topic-creation.md) — why the dispatcher creates a missing event topic itself, why `Topology.Publishes` exists, and why the installer creates declared and mapped event topics
- [Require a mapping or declaration to publish an interface or abstract event type](decisions/2026-12-01-unmapped-interface-publish.md) — why publishing an unmapped interface or abstract event type throws, and why the transport does not route it through subscription filters
- [Honor a dead-letter topic configured on a subscription](decisions/2026-11-18-dead-letter-topic.md) — how recoverability fits within Pub/Sub's delivery attempt budget, and why the transport moves a message to the error queue on its last delivery
- [Move messages the receiver cannot read to the error queue](decisions/2026-11-18-unreadable-messages.md) — where a message whose overflow headers cannot be read goes, and why the error queue copy is changed so ServiceControl can read it
- [Stop and deregister a pump whose event subscription was deleted](decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md) — why a pump whose shared event subscription was deleted by another instance or deployment stops and forgets it instead of raising a critical error
- [Dead-letter delivery attempt measurements](appendices/dead-letter-delivery-attempts.md) — how Pub/Sub counts `delivery_attempt` for each way of completing a message, and when it forwards to the dead-letter topic
- [Delayed retry allocation and cost measurements](appendices/delayed-retry-costs.md) — which allocation, network, and throughput costs no-copy retries avoid
- [Publish batching and message reliability](publish-batching-reliability.md) — how Pub/Sub's internal publish batching works, and why it does not risk message loss
- [Testing and CI](testing.md) — how the test projects and CI share one Google Cloud project, why acceptance test fixtures get their own resource prefix, and which Pub/Sub quota limits concurrency
- [Load testing](load-testing.md) — what the load-test app checks under load, which checks a run must pass, and how to run it against a dedicated project
- [Trimming and Native AOT](trimming-and-aot.md) — why the transport enables the trim and AOT analyzers instead of claiming compatibility, and how to recheck

## Guidelines

No guidelines exist yet.

## Upstream contracts

- [NServiceBus: message receivers](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md) — what core expects from `GooglePubSubMessageReceiver` for concurrency, stopping, cancellation, long-running handlers, and event subscriptions
- [NServiceBus: infrastructure setup](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md) — what core expects the transport to create for installers and sending addresses, and how subscriptions relate to installers
- [NServiceBus: message dispatchers](https://github.com/Particular/NServiceBus/blob/master/docs/message-dispatchers.md) — what core expects from `GooglePubSubMessageDispatcher` for lifecycle, concurrency, batching, and per-operation `DispatchConsistency`
- [NServiceBus: recoverability](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md) — what core expects from `GooglePubSubMessageReceiver` when `OnMessage` fails, including how to act on `ErrorHandleResult`
- [NServiceBus: logging](https://github.com/Particular/NServiceBus/blob/master/docs/logging.md) — when core guarantees an `ILoggerFactory`, and how components should log
- [NServiceBus: trimming and Native AOT](https://github.com/Particular/NServiceBus/blob/master/docs/trimming-and-aot.md) — when the transport may claim trimming and Native AOT compatibility, and which analyzers to enable otherwise
- [NServiceBus: for downstream components](https://github.com/Particular/NServiceBus/blob/master/docs/README.md#for-downstream-components) — every contract NServiceBus documents for transports, persisters, and serializers

## Decisions and rationale

- [Architecture and design decisions](decisions/)

### Decisions recorded in pull requests

A pull request appears here only when it is the canonical record for a decision area. It establishes a durable constraint or convention, or rejects an alternative likely to return, and no `docs/` file or ADR covers it. This list omits bug fixes and routine changes; find them with `git log` and `gh pr view`.

Keep this index current when a canonical source is added, replaced, or retired; link, do not copy.

| Pull request | Decision area |
|---|---|
| [#15](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/15) | Configuration binding, publish batching settings, project ID discovery, and publisher shutdown |
| [#113](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/113) | Setting `NServiceBus.ContentType` from the `content-type` attribute: only when absent, exact name only, and not in the CloudEvents package |
