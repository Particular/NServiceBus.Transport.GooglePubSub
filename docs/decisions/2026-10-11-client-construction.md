# Construct and configure Google Cloud clients

## Context

The Google Cloud Pub/Sub SDK provides `IServiceCollection` methods that register client singletons:

- `AddPublisherServiceApiClient` and `AddSubscriberServiceApiClient`: project-scoped administration clients
- `AddPublisherClient` and `AddSubscriberClient`: topic-scoped and subscription-scoped clients

The transport uses each client at a different scope:

| Client | Scope | Lifecycle |
|---|---|---|
| `PublisherServiceApiClient` | Project | One per endpoint, created during initialization |
| `SubscriberServiceApiClient` | Project | One per endpoint, created during initialization |
| `PublisherClient` | Topic | One per destination, created on first dispatch |
| `SubscriberClient` | Subscription | One per receiver, created during initialization |

The high-level registration methods require a topic or subscription during service registration. The transport discovers publish destinations while it dispatches messages.

The transport also needs a project ID to build resource names. Google client builders require a fully qualified `TopicName` or `SubscriptionName`. Runtime metadata only identifies the current Google Cloud project. It cannot identify another project that hosts the Pub/Sub resources.

Authentication does not identify resource ownership. Google documents [cross-project communication](https://cloud.google.com/pubsub/docs/access-control), where a service account from one project publishes to a topic in another, and [cross-project subscriptions](https://cloud.google.com/pubsub/docs/create-subscription). Pub/Sub [attributes quota and billing](https://cloud.google.com/pubsub/quotas) to different projects:

| Concern | Project |
|---|---|
| Topics and subscriptions | The project in the resource name |
| Billing | Always the project that contains the resource |
| Quota | The project associated with the credentials, unless the caller sets a quota project |

The credential's project therefore cannot stand in for the resource project.

GAX can resolve `ChannelCredentials`, `ICredential`, or `GoogleCredential` when a builder receives an `IServiceProvider`. [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/application-default-credentials) provides the fallback when no credential is registered.

`HostSettings.ServiceProvider` can be `null` during transport tests. Client construction must therefore work without dependency injection (DI).

## Decision

`PubSubClientFactory` constructs every Google Cloud client used by the transport. The transport does not resolve pre-built clients from DI.

`GooglePubSubTransport` does not expose a credential property. Hosted applications register credentials in DI:

```csharp
services.AddSingleton(GoogleCredential.FromJson(json));
```

The factory calls `ClientBuilderBase<T>.BuildAsync(IServiceProvider, CancellationToken)` when DI is available. GAX then resolves credentials, logging, and a registered `GrpcAdapter`. Without DI, the factory calls `BuildAsync(CancellationToken)` and GAX uses ADC.

`GooglePubSubTransportOptions.ProjectId` identifies the project that contains the Pub/Sub resources. The transport uses these sources in order when the property is empty:

1. `GOOGLE_CLOUD_PROJECT`
2. `GCLOUD_PROJECT`
3. `Platform.InstanceAsync().ProjectId`

Initialization fails when none of these sources provides a project ID.

The factory connects gRPC channel logging to the NServiceBus service provider when the application has not registered a gRPC transport adapter. An explicitly configured adapter, or a registered `GrpcNetClientAdapter` or `GrpcCoreAdapter`, takes precedence. A registered `RestGrpcAdapter` does not, because Pub/Sub clients use gRPC and GAX skips that adapter.

Implemented in [pull request #15](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/15).

## Consequences

- Admin and high-level clients share the service endpoint (`GooglePubSubTransportOptions.ServiceEndpoint`), emulator policy, project ID, and credential resolution path.
- The transport captures bindable settings at construction. See [transport configuration](../configuration.md) for the binding API and lifecycle.
- Credentials stay outside configuration binding and the transport object.
- GAX controls credential precedence and token refresh.
- Google runtime project discovery remains a fallback for deployments hosted on Google Cloud.
- The factory uses ADC when no service provider is available.
- Users register `AddGrpcNetClientAdapter` only when they need custom `GrpcChannelOptions` or another adapter.
- The transport exposes supported behavior through focused properties and DI instead of callbacks for complete Google client builders.
- GAX also applies a registered `Google.Api.Gax.Grpc.GrpcChannelOptions` and a registered `CallInvoker`. A `CallInvoker` replaces channel creation, so GAX rejects it when `Endpoint` or credentials are also set.
- `Grpc.Net.Client` logs every non-OK status at `Information`, which is the host's default level. This includes statuses the transport handles: `AlreadyExists` during installation and `NotFound` for unprovisioned event topics. Users who find these entries noisy can set the `Grpc.Net.Client` category to `Warning`. Connection and call diagnostics use `Debug` and `Trace`, so they appear only when users lower the level.

## Alternative approaches

### Expose complete client builders through callbacks

Builder callbacks would expose settings that conflict with transport-owned resource names, service endpoint selection, batching, and concurrency. They would also make unsupported features such as message ordering appear configurable. Focused transport properties can be added when a supported use case requires them.

### Expose a credential property

A `Credential` property would duplicate GAX credential resolution in hosted applications. It would also put a runtime authentication object on a configuration model. ADC covers environments without a service provider.

### Register high-level clients through DI

`AddPublisherClient` and `AddSubscriberClient` each register one singleton for a known resource name. The transport cannot register publishers for destinations that it has not discovered yet.

### Register administration clients through DI

The transport could resolve `PublisherServiceApiClient` and `SubscriberServiceApiClient` from DI. It would still need to construct high-level clients and support a path without DI.

Independent registrations could also use a different service endpoint or emulator policy. The administration and data clients would then operate against different Pub/Sub services.

### Require DI

Requiring DI would break the NServiceBus transport test framework, which can initialize transports without a service provider.

### Follow the Azure Service Bus client-registration pattern

The Azure Service Bus transport constructs `ServiceBusClient` instances itself. It does not resolve clients registered through the Azure SDK's `AddServiceBusClient` method. The Azure Functions transport resolves credentials from DI because its host requires DI.
