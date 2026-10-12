# Client construction: transport-owned builders, not DI-registered singletons

## Context

The Google Cloud PubSub .NET SDK ships `IServiceCollection` extension methods that register pre-built client singletons:

- `AddPublisherServiceApiClient` / `AddSubscriberServiceApiClient` — project-scoped admin clients.
- `AddPublisherClient` / `AddSubscriberClient` — topic- or subscription-scoped high-level clients.

These follow the same pattern used by Firestore (`AddFirestoreDb`) and the Azure SDK (`AddServiceBusClient`). The transport needs all four client types, and using these methods would align with Google's documented DI guidance.

The transport builds four distinct client types internally:

| Client | Scope | Lifecycle |
|---|---|---|
| `PublisherServiceApiClient` | project | one per endpoint, created at `Initialize` |
| `SubscriberServiceApiClient` | project | one per endpoint, created at `Initialize` |
| `PublisherClient` | topic | one per destination, created lazily on first dispatch |
| `SubscriberClient` | subscription | one per receive endpoint, created at `Initialize` |

The transport must also know the project that owns its Pub/Sub resources. Google client builders do not expose a common project ID setting: `PublisherClientBuilder` requires a fully qualified `TopicName`, `SubscriberClientBuilder` requires a fully qualified `SubscriptionName`, and admin operations likewise use project-qualified resource names. Google runtime metadata can discover the current project on GCE, GKE, Cloud Run, and App Engine, but cannot identify an arbitrary target project and is unavailable in many local or externally hosted environments. The authentication project, quota project, and project containing the Pub/Sub resources may also be different.

The transport also has a hard constraint: `HostSettings.ServiceProvider` is `null` during transport test runs (`NServiceBusTransportTest`). Any code path that requires DI breaks the entire transport test suite.

## Decision

The transport constructs all clients itself via `PubSubClientFactory`. It does not resolve pre-built client instances from DI.

`GooglePubSubTransport.ProjectId` identifies the project containing the topics and subscriptions. When it is not explicitly set, the transport checks `GOOGLE_CLOUD_PROJECT`, then `GCLOUD_PROJECT`, then uses `Platform.InstanceAsync().ProjectId` to discover the project from Google runtime metadata. Initialization fails with an actionable error if none of those sources provides a project ID.

`PubSubClientFactory` calls `ClientBuilderBase<T>.BuildAsync(IServiceProvider, ct)` when a service provider is available. This is a GAX-level hook that picks up DI-registered credentials (`GoogleCredential`, `ICredential`, `ChannelCredentials`), the gRPC adapter (`AddGrpcNetClientAdapter`), and `ILogger<T>` — without the transport owning or caching the registered object.

Implemented in pull request #NNN.

## Consequences

- Credentials, logging, and gRPC adapter all flow through DI via the existing `BuildAsync(IServiceProvider, ct)` mechanism. Users register `GoogleCredential` or call `AddGrpcNetClientAdapter()` as they would for any Google Cloud client.
- Transport tests continue to work: `BuildAsync(ct)` uses [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/application-default-credentials) — the credential resolution chain built into the Google auth library that checks `GOOGLE_APPLICATION_CREDENTIALS`, `gcloud auth application-default login`, and the attached service account when running on GCP — when no service provider is available.
- Project ID remains separate from credentials because an identity from one project may access Pub/Sub resources in another, and a quota project identifies billing rather than resource ownership. The explicit property also supports configuration binding; Google runtime discovery remains a fallback rather than the only source.
- The transport sets `EmulatorDetection` and `Endpoint` on every builder it creates. `EmulatorDetection` tells GAX whether to redirect all traffic to the address in `PUBSUB_EMULATOR_HOST`; `Endpoint` overrides the default regional service address. Both are deployment-level settings that apply equally to admin clients and high-level clients, and they must be consistent across all four client types for the transport to function correctly. Owning the builders ensures they cannot diverge.
- Users who need builder-level customisation beyond credentials and logging use the `Customize*` callbacks on `GooglePubSubTransport` (e.g. `CustomizePublisherClient`). This is a narrower surface than the full `Add*` API, but it covers the same builder properties.

## Alternative approaches

**`AddPublisherClient` / `AddSubscriberClient`** — not applicable. Both register a singleton for a single, statically-known topic or subscription name. The transport creates one `PublisherClient` per destination discovered at runtime and one `SubscriberClient` per receive endpoint configured at startup. There is no single topic or subscription name to provide at DI registration time.

**`AddPublisherServiceApiClient` / `AddSubscriberServiceApiClient`** — structurally possible but rejected for three reasons. First, the transport test constraint requires a non-DI fallback anyway, so two code paths exist regardless. Second, `EmulatorDetection` and `Endpoint` are set on the transport; if a user registers the admin client independently they may configure different values, and the mismatch is silent. Third, if the user also registers these clients for their own application code (e.g. to create topics from a deployment step), the transport consuming the same singleton inherits their configuration choices. Using `BuildAsync(IServiceProvider, ct)` instead keeps the transport in control of its own clients while still picking up credentials and logging from DI.

**Require DI (drop the non-DI fallback)** — rejected. The transport test framework creates `HostSettings` without a service provider and this cannot be changed without modifying NServiceBus Core. Dropping the fallback would break every transport test, which rely on ADC for credentials in CI.

**Portfolio precedent (ASB transport)** — the Azure Service Bus transport does not resolve `ServiceBusClient` from DI either. It constructs clients directly from a connection string or `TokenCredential` passed at construction time. The Azure Functions serverless transport resolves credentials via `AzureComponentFactory` from DI, but that is a separate component that asserts DI availability and throws if it is absent. Neither uses the Azure SDK's `AddServiceBusClient` extension.
