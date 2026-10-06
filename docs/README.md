# Engineering context

## About this repository

NServiceBus.Transport.GooglePubSub is the NServiceBus transport for Google Cloud Pub/Sub, producing the `NServiceBus.Transport.GooglePubSub` NuGet package. For local build and test steps see the `README.md`.

- `src/` — the `NServiceBus.Transport.GooglePubSub.slnx` solution, with the transport and its tests
- `docs/` — engineering context and architecture decision records

## Start here

- [README.md](../README.md) — how to build, run, and test locally
- [Contributing](https://docs.particular.net/platform/contributing) — contribution process
- [Google Cloud Pub/Sub documentation](https://cloud.google.com/pubsub/docs) — the messaging service this transport targets; explains delivery guarantees, subscription types, retry policies, and dead-lettering

## Architecture and design

This repository tracks no design pages yet. When one is added, it will be linked here as the source that explains why the repository is designed the way it is.

## Decisions and rationale

- [Architecture and design decisions](decisions/)

### Decisions recorded in pull requests

A pull request is listed here only when it is the canonical record for a decision area: it establishes a durable constraint or convention, or rejects an alternative likely to return, and no `docs/` file or ADR covers it. Bug fixes and routine changes are not listed; recover them from `git log` and `gh pr view`.

Keep this index current when a canonical source is added, replaced, or retired; link, do not copy.