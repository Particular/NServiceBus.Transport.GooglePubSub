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

This repository has no design pages yet. Link each design page here when it is added.

- [Credential resolution: DI only, no transport property](decisions/2026-10-10-credential-resolution.md) — why `GooglePubSubTransport` has no `Credential` property and how credentials reach GCP clients.
- [Client construction: transport-owned builders, not DI-registered singletons](decisions/2026-10-11-client-construction.md) — why the transport does not resolve pre-built clients via `AddPublisherServiceApiClient` and related extension methods.

## Decisions and rationale

- [Architecture and design decisions](decisions/)

### Decisions recorded in pull requests

A pull request appears here only when it is the canonical record for a decision area. It establishes a durable constraint or convention, or rejects an alternative likely to return, and no `docs/` file or ADR covers it. This list omits bug fixes and routine changes; find them with `git log` and `gh pr view`.

Keep this index current when a canonical source is added, replaced, or retired; link, do not copy.

| Pull request | Decision area |
|---|---|
| _to be filled in after PR creation_ | `PubSubClientFactory` as the single place for all GCP client creation; credential resolution via DI only (see ADR); `IConfiguration.Bind` replaces `FromOptions`; flat batching properties (`MaxOutstandingMessages`, `MaxOutstandingBytes`, `PublishDelay`); `ProjectId` auto-detection at startup; publisher `ShutdownAsync` lifecycle fix. |