# Let the transport construct Google Cloud clients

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

Authentication does not identify resource ownership. An identity from one project can access resources in another. A quota project identifies billing and quota, not the location of topics and subscriptions.

`HostSettings.ServiceProvider` can be `null` during transport tests. Client construction must therefore work without DI.

## Decision

`PubSubClientFactory` constructs every Google Cloud client used by the transport. The transport does not resolve pre-built clients from DI.

`GooglePubSubTransport.ProjectId` identifies the project that contains the Pub/Sub resources. The transport uses these sources in order when the property is empty:

1. `GOOGLE_CLOUD_PROJECT`
2. `GCLOUD_PROJECT`
3. `Platform.InstanceAsync().ProjectId`

Initialization fails when none of these sources provides a project ID.

The factory calls `ClientBuilderBase<T>.BuildAsync(IServiceProvider, CancellationToken)` when DI is available. GAX then resolves credentials, logging, and a registered `GrpcAdapter`. Without DI, the factory calls `BuildAsync(CancellationToken)`.

The factory connects gRPC channel logging to the NServiceBus service provider when the application has not registered a `GrpcAdapter`. An explicitly configured or registered adapter takes precedence.

Implemented in [pull request #15](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/15).

## Consequences

- Admin and high-level clients share the transport's endpoint, emulator policy, project ID, and credential resolution path.
- Users can bind deployment settings to `GooglePubSubTransport` without binding credentials.
- Google runtime project discovery remains a fallback for deployments hosted on Google Cloud.
- The factory uses ADC when no service provider is available.
- The four `Customize*` callbacks provide access to each Google client builder.
- Users register `AddGrpcNetClientAdapter` only when they need custom `GrpcChannelOptions` or another adapter.

## Alternative approaches

### Register high-level clients through DI

`AddPublisherClient` and `AddSubscriberClient` each register one singleton for a known resource name. The transport cannot register publishers for destinations that it has not discovered yet.

### Register administration clients through DI

The transport could resolve `PublisherServiceApiClient` and `SubscriberServiceApiClient` from DI. It would still need to construct high-level clients and support a path without DI.

Independent registrations could also use a different endpoint or emulator policy. The administration and data clients would then operate against different Pub/Sub services.

### Require DI

Requiring DI would break the NServiceBus transport test framework, which can initialize transports without a service provider.

### Follow the Azure Service Bus client-registration pattern

The Azure Service Bus transport constructs `ServiceBusClient` instances itself. It does not resolve clients registered through the Azure SDK's `AddServiceBusClient` method. The Azure Functions transport resolves credentials from DI because its host requires DI.
