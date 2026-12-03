# Engineering context

## About this repository

NServiceBus.Transport.GooglePubSub is the NServiceBus transport for Google Cloud Pub/Sub. It produces the `NServiceBus.Transport.GooglePubSub` NuGet package.

- `src/` — the `NServiceBus.Transport.GooglePubSub.slnx` solution, with the transport and its tests
- `docs/` — engineering context and architecture decision records

## Start here

- [README.md](../README.md) — how to build, run, and test locally
- [Contributing](https://docs.particular.net/platform/contributing) — contribution process
- [Google Cloud Pub/Sub documentation](https://cloud.google.com/pubsub/docs) — the messaging service this transport targets, including delivery guarantees, subscription types, retry policies, and dead-lettering

## Architecture and design

These pages describe the current design. While the package version is at most 1.0.0, they carry no migration history from earlier implementations; that history stays in Git and pull requests.

- [Topology](topology.md) — how queues and events map to topics and subscriptions, which of them the installer creates, and how to set up a dead-letter topic
- [Transport configuration](configuration.md) — which settings support configuration binding, when the transport captures them, how the transport applies and logs `EmulatorDetection`, which subscription retention it requires, and when it warns about a dead-letter policy
- [Logging](logging.md) — where the transport gets its logger
- [Message headers](message-headers.md) — how headers map to Pub/Sub attributes, how headers that exceed attribute limits travel in the body, and why headers with empty or null values are lost
- [Construct and configure Google Cloud clients](decisions/2026-10-11-client-construction.md) — why the transport owns client construction, credential resolution, and project selection
- [Exactly-once delivery](decisions/2026-10-14-exactly-once-delivery.md) — why the transport does not expose Pub/Sub's exactly-once delivery setting
- [Share one service endpoint between publisher and subscriber clients](decisions/2026-10-15-shared-service-endpoint.md) — why `ServiceEndpoint` is a single transport-wide setting rather than one per direction
- [Receive via SubscriberServiceApiClient's StreamingPull](decisions/2026-10-20-streaming-pull.md) — why receiving is built on the lower-level client and a `StreamingPull` connection, not `SubscriberClient` or unary `Pull`
- [Carry headers that exceed Pub/Sub attribute limits in the message body](decisions/2026-10-31-header-overflow.md) — why headers that do not fit as attributes travel in the body instead of being shortened, always wrapped, or made optional
- [Delay retries by setting the ack deadline of the received message](decisions/2026-10-15-delayed-retries-ack-deadline.md) — why delayed retries are limited to 600 seconds, how they guard against subscription retention expiry, why the stream's flow-control limit is ten times the concurrency limit, and why delayed sends and saga timeouts throw
- [Enforce TimeToBeReceived against each message's own publish time](decisions/2026-10-30-time-to-be-received.md) — how the transport enforces `TimeToBeReceived` without Pub/Sub's native support for it, and how it corrects for clock skew between the receiving machine and Pub/Sub's server clock
- [Create a missing event topic before the first publish to it](decisions/2026-11-20-publisher-creates-missing-event-topics.md) — why the dispatcher creates a missing event topic itself
- [Create the topics of declared published event types during installation](decisions/2026-11-26-declare-published-event-types.md) — why `Topology.Publishes` exists, and why the installer creates declared and mapped event topics
- [Require a mapping or declaration to publish an interface or abstract event type](decisions/2026-12-01-unmapped-interface-publish.md) — why publishing an unmapped interface or abstract event type throws, and why the transport does not route it through subscription filters
- [Honor a dead-letter topic configured on a subscription](decisions/2026-11-18-dead-letter-topic.md) — how recoverability fits within Pub/Sub's delivery attempt budget, and why the transport moves a message to the error queue on its last delivery
- [Move messages the receiver cannot read to the error queue](decisions/2026-11-18-unreadable-messages.md) — where a message whose overflow headers cannot be read goes, and why the error queue copy is changed so ServiceControl can read it
- [Overlap CI setup and parallelize test execution](decisions/2026-11-30-ci-parallelism.md) — why Google Cloud authentication runs in the background, and why acceptance-test fixtures run concurrently with a per-fixture resource prefix
- [Stop and deregister a pump whose event subscription was deleted](decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md) — why a pump whose shared event subscription was deleted by another instance or deployment stops and forgets it instead of raising a critical error
- [Dead-letter delivery attempt measurements](appendices/dead-letter-delivery-attempts.md) — how Pub/Sub counts `delivery_attempt` for each way of completing a message, and when it forwards to the dead-letter topic
- [Delayed retry allocation and cost measurements](appendices/delayed-retry-costs.md) — which allocation, network, and throughput costs no-copy retries avoid
- [Publish batching and message reliability](publish-batching-reliability.md) — how Pub/Sub's internal publish batching works, and why it does not risk message loss
- [Trimming and Native AOT](trimming-and-aot.md) — why the transport enables the trim and AOT analyzers instead of claiming compatibility, and how to recheck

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
