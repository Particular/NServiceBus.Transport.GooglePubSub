# Configure the Google Pub/Sub transport

Bind `GooglePubSubTransportOptions` to a configuration section, then pass it to the transport constructor:

```csharp
using System;
using Microsoft.Extensions.Configuration;
using NServiceBus;

var options = new GooglePubSubTransportOptions();
configuration.GetSection("GooglePubSub").Bind(options);

options.PublishBatchDelay = TimeSpan.FromMilliseconds(25);

var transport = new GooglePubSubTransport(options);
transport.Topology.PublishTo<MyEvent>("my-topic");
endpointConfiguration.UseTransport(transport);
```

The application supplies `configuration`, `endpointConfiguration`, and the `MyEvent` message type. Binding requires the `Microsoft.Extensions.Configuration.Binder` package.

`Get<GooglePubSubTransportOptions>()` can also create and bind the options. The section name is chosen by the application.

## Settings

| Property | Default | Purpose |
|---|---|---|
| `ProjectId` | `null` | Identifies the project containing the Pub/Sub resources; initialization discovers it when empty. |
| `ResourceNamePrefix` | `null` | Prepended to every queue, topic, and subscription name the transport generates by default, including default event topics. Lets multiple deployments share one Pub/Sub project without colliding. Explicit `Topology.PublishTo`/`SubscribeTo` topic ids are used as given. |
| `ServiceEndpoint` | `null` | Overrides the standard Pub/Sub service endpoint. The emulator does not use it; see [Emulator detection](#emulator-detection). |
| `EmulatorDetection` | `ProductionOnly` | Selects Google Cloud Pub/Sub or the Pub/Sub emulator. See [Emulator detection](#emulator-detection). |
| `PublishBatchMaxMessages` | `null` | Sets the publish batch message-count threshold; `null` uses the SDK default. |
| `PublishBatchMaxBytes` | `null` | Sets the publish batch byte-count threshold; `null` uses the SDK default. |
| `PublishBatchDelay` | `null` | Sets the time before a partial publish batch is flushed; `null` uses the SDK default. |
| `MaxAutoLeaseRenewalDuration` | `null` (60 minutes) | Caps how long the receiver keeps extending a received message's ack deadline while a handler is still running. The cap counts from the start of the handler; a message waiting for a concurrency slot is renewed until it starts. Must be between zero (disables renewal of running handlers) and 12 hours. |
| `TimeToWaitBeforeTriggeringCircuitBreaker` | `null` (2 minutes) | How long a subscription's StreamingPull connection tolerates sustained trouble before the transport takes the drastic action for that kind of subscription: a critical error for the endpoint's own queue, or for an event subscription failing for any other reason than having been deleted; the grace period before retiring the pump for an event subscription whose native subscription was deleted. Must be greater than zero. See [Stop and deregister a pump whose event subscription was deleted](decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md). |

`Topology` remains a code-based configuration API on the transport. The [client-construction decision](decisions/2026-10-11-client-construction.md) explains why the transport owns clients and resolves credentials through dependency injection (DI).

### Emulator detection

The transport passes `EmulatorDetection` to every Google client builder. The builder reads the address of the [Pub/Sub emulator](https://docs.cloud.google.com/pubsub/docs/emulator) from the `PUBSUB_EMULATOR_HOST` environment variable and applies Google's [`EmulatorDetection`](https://docs.cloud.google.com/dotnet/docs/reference/Google.Api.Gax/latest/Google.Api.Gax.EmulatorDetection) rules:

| Value | `PUBSUB_EMULATOR_HOST` is set | `PUBSUB_EMULATOR_HOST` is not set |
|---|---|---|
| `ProductionOnly` | Throws. | Connects to Google Cloud Pub/Sub. |
| `EmulatorOnly` | Connects to the emulator. Throws when `ServiceEndpoint` is set, or when a `ChannelCredentials`, `ICredential`, or `GoogleCredential` is registered in DI. | Throws. |
| `EmulatorOrProduction` | Connects to the emulator, and ignores `ServiceEndpoint` and registered credentials. | Connects to Google Cloud Pub/Sub. |
| `None` | Connects to Google Cloud Pub/Sub, and ignores the variable. | Connects to Google Cloud Pub/Sub. |

A throw is an `InvalidOperationException` from the client builder. Its message names the variable or the builder property that conflicts, such as `Endpoint` for `ServiceEndpoint`. It occurs when the transport builds a client, not when the options are set.

When the transport uses the emulator, it logs that at startup. With `EmulatorOnly`, it logs the emulator host as information. With `EmulatorOrProduction`, it logs a warning, because the variable alone then sends every call to an unauthenticated, unencrypted endpoint. With `ProductionOnly` and `None`, it logs nothing about the emulator.

## Configuration lifecycle

The options object stays mutable. The transport copies all values into a private options snapshot during construction. Later mutations or configuration binding cannot change that transport.

Omitting the constructor argument, or passing `null`, uses the options defaults. Each transport captures its own settings, even when transports share an options object.

Initialization resolves an empty project ID from `GOOGLE_CLOUD_PROJECT`, `GCLOUD_PROJECT`, or Google Cloud runtime metadata, in that order. It fails when no project ID is available.

The transport then creates immutable internal settings from the snapshot and the resolved project ID. All runtime components use these settings for the resource project.

Administration clients, subscribers, and lazily created publishers use the captured settings. Configuration reload does not reconfigure a running transport; construct a new transport and restart the endpoint to apply changes.

Applications using Microsoft's options services can pass `IOptions<GooglePubSubTransportOptions>.Value` to the constructor. The transport does not require these services or subscribe to `IOptionsMonitor<T>` updates.

The capture boundary applies only to `GooglePubSubTransportOptions`. Configure topology mappings and inherited NServiceBus transport settings before endpoint startup.

See Microsoft's [options pattern guidance](https://learn.microsoft.com/en-us/dotnet/core/extensions/options) and [guidance for library authors](https://learn.microsoft.com/en-us/dotnet/core/extensions/options-library-authors) for binding and DI registration.

## Subscription retention

The transport accepts any message retention that Pub/Sub allows on a receiving subscription. It creates subscriptions with seven-day retention, including event subscriptions created without installers. Existing subscriptions are not modified.

Subscribing to an event reads `MessageRetentionDuration` with `GetSubscription` while checking that the event subscription exists. This happens for each subscribe call, before or while the endpoint runs. The receiver caches the first retention value returned, so starting the pump does not read the subscription again. For the input queue and for event subscriptions found at initialization without a subscribe call, the receiver reads retention when it first starts the pump. The receiving identity needs `pubsub.subscriptions.get`, even when installers are disabled; see [Provisioning without installers](topology.md#provisioning-without-installers) for the roles that grant it.

Subscription retention limits how long a message can keep retrying. Pub/Sub counts retention from the message's publish time. A delayed retry changes the ack deadline instead of publishing a new message, so the publish time stays the same across all retries. Before scheduling a delayed retry, the transport checks the remaining retention. The remaining time must exceed the retry delay, rounded up to whole seconds, plus a 30-second safety margin. Otherwise, the transport moves the message to the error queue.

A message can therefore retry until its subscription's retention, counted from the first publish, runs out. For transport-created subscriptions, that is about seven days. The recoverability policy usually stops retries much earlier: the default policy uses three delayed retries of 10, 20, and 30 seconds. Retention also limits how long an unacknowledged message survives an endpoint outage, because Pub/Sub drops it silently when retention expires. When provisioning subscriptions, choose a retention that covers both the recoverability policy and the longest outage the endpoint must survive.

NServiceBus stops delayed retries when more than one day has passed since the previous delayed retry. Core refreshes `NServiceBus.Retries.Timestamp` on each delayed retry, and this transport limits each delay to 600 seconds. As a result, the one-day check affects only a message that returns after a long outage.

The transport uses subscription retention, without relying on any longer topic retention. The receiver caches the value, so later pump restarts, including those from a concurrency change, do not read it again. The transport does not detect external changes until the endpoint restarts, so a reduction in retention can expire a message before its delayed retry.

See [Pub/Sub subscription retention](https://cloud.google.com/pubsub/docs/reference/rest/v1/projects.subscriptions#Subscription) and the [delayed retries decision](decisions/2026-10-15-delayed-retries-ack-deadline.md).

## Dead-letter policy check

The receiver reads each subscription's dead-letter policy from the same `GetSubscription` response as its retention, and caches it the same way. This includes event subscriptions added while the endpoint runs.

For each subscription with a dead-letter policy, the receiver logs a warning when `MaxDeliveryAttempts` is less than (1 + immediate retries) × (1 + delayed retries) of the default recoverability policy, 24 with the defaults. A `MaxDeliveryAttempts` of 0 counts as 5, as in Pub/Sub. The warning names the subscription and the number of attempts the policy needs, and states that failing messages reach the error queue with fewer retries than configured. To remove it, increase `MaxDeliveryAttempts` on the subscription to that number; Pub/Sub accepts up to 100.

The check is a warning, not a startup failure, because a custom recoverability policy can request any number of retries. It uses the default policy's settings even when a custom policy is configured. In raw mode, the host has no recoverability settings, and the receiver skips the check.

See [Dead-letter topic](topology.md#dead-letter-topic) for what happens on a message's last delivery and for the rest of the setup.

## Connection model

A service endpoint is a network address (host:port) that a gRPC client connects to, for example `pubsub.googleapis.com:443`, or a regional one like `us-central1-pubsub.googleapis.com:443`.

| Concept | What it actually is | Where it lives in this transport |
|---|---|---|
| **Service endpoint** | The network address to connect to | `ServiceEndpoint` → `ClientBuilderBase.Endpoint`, applied in `PubSubClientFactory.ApplyCommonTransportSettings` |
| **Credentials** | How the channel authenticates to that endpoint | Resolved by GAX; see [Credentials and client customization](#credentials-and-client-customization) below |
| **gRPC adapter** | Which underlying gRPC implementation builds the connection | `builder.GrpcAdapter`; see [Credentials and client customization](#credentials-and-client-customization) below |
| **Channel** | The live network connection(s) to the service endpoint, built by the chosen adapter using those credentials. Multiplexes many concurrent RPC calls | `ChannelBase` / `Grpc.Net.Client.GrpcChannel`; tracked via `builder.LastCreatedChannel` and `PubSubClientFactory.ownedAdminChannels` for the clients this factory owns |
| **Client** | The generated, strongly-typed API surface that issues RPCs over a channel | `PublisherServiceApiClient` / `SubscriberServiceApiClient` (topic/subscription **administration**); `PublisherClient` (**publish**); `SubscriberServiceApiClient` (**receive**) |
| **Emulator detection** | Short-circuits all of the above when the local Pub/Sub emulator is in use | `EmulatorDetection`; see [Emulator detection](#emulator-detection) |

A `ClientBuilderBase<TClient>` is what ties these inputs together. Given a service endpoint, a gRPC adapter, credentials, and the emulator-detection policy, building it produces both a channel (the live connection) and a client (the typed wrapper bound to that channel):

```mermaid
flowchart LR
    SE["Service endpoint<br/>(host:port)"]
    ED["Emulator detection"]
    AD["gRPC adapter<br/>(GrpcNetClientAdapter by default)"]
    CR["Credentials<br/>(DI or Application Default Credentials)"]

    SE --> B
    ED --> B
    AD --> B
    CR --> B

    B["ClientBuilderBase&lt;TClient&gt;.BuildAsync()<br/>(PublisherClientBuilder,<br/>PublisherServiceApiClientBuilder, SubscriberServiceApiClientBuilder)"]

    B --> CH["gRPC channel<br/>(owned, or pooled and shared process-wide)"]
    CH --> CL["Client"]

    CL --> ADM["Administration clients<br/>PublisherServiceApiClient<br/>SubscriberServiceApiClient<br/>(create/delete topics and subscriptions)"]
    CL --> DATA["Data-plane clients<br/>PublisherClient (publish)<br/>SubscriberServiceApiClient (receive)"]
```

Pub/Sub separates **administration** (creating and deleting topics and subscriptions) from **data-plane operations** (publishing or receiving messages). Publishing uses `PublisherClient`. Receiving uses the same `SubscriberServiceApiClient` as subscription administration; the [StreamingPull decision](decisions/2026-10-20-streaming-pull.md) explains why receiving does not use `SubscriberClient`. All clients go through the same `ApplyCommonTransportSettings`/`BuildAsync` path in `PubSubClientFactory`, so one `ServiceEndpoint` setting applies consistently to every client the transport builds, administration and data-plane alike.

## Credentials and client customization

The transport constructs its own Google Cloud clients. It does not use pre-built clients registered in DI.

GAX resolves `ChannelCredentials`, `ICredential`, or `GoogleCredential` from the host's service provider. If no credential is registered, it uses [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials).

For example, an application can register a `GoogleCredential`:

```csharp
using Google.Apis.Auth.OAuth2;
using Microsoft.Extensions.DependencyInjection;

services.AddSingleton(GoogleCredential.FromJson(json));
```

The application supplies `services` and the credential JSON in `json`.

Register `AddGrpcNetClientAdapter` when you need custom `GrpcChannelOptions`, or register another gRPC transport adapter. Otherwise, the factory configures the default adapter to use the host's service provider for [channel logging](logging.md#grpc-channel-logging). A registered `RestGrpcAdapter` does not take precedence because Pub/Sub clients use gRPC and GAX skips that adapter.

GAX also applies a registered `Google.Api.Gax.Grpc.GrpcChannelOptions` and a registered `CallInvoker`. A `CallInvoker` replaces channel creation, so GAX rejects it when an endpoint or credentials are also set.
