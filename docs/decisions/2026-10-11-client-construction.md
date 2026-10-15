# Construct and configure Google Cloud clients

## Context

The Google Cloud Pub/Sub SDK provides `AddPublisherServiceApiClient` and `AddSubscriberServiceApiClient` methods to register administration clients through dependency injection (DI). Its `AddPublisherClient` and `AddSubscriberClient` methods register high-level clients for a known topic or subscription.

The transport uses these clients at different scopes and times:

| Client | Transport usage | Lifecycle |
|---|---|---|
| `PublisherServiceApiClient` | Topic administration | Created on first use and shared by the endpoint |
| `SubscriberServiceApiClient` | Subscription administration | Created on first use and shared by the endpoint |
| `PublisherClient` | Publishing to a topic | Created on first dispatch and cached per destination |
| `SubscriberClient` | Receiving from a subscription | Created when a subscription pump starts |

Receiving now uses `SubscriberServiceApiClient` instead of `SubscriberClient`. See [Delay retries by setting the ack deadline of the received message](2026-10-15-delayed-retries-ack-deadline.md).

The transport discovers publish destinations during dispatch. Receivers can add subscription pumps after startup. These resources are not all known during service registration.

Pub/Sub resource names include a project ID. Credentials can belong to another project, as Google documents for [cross-project communication](https://cloud.google.com/pubsub/docs/access-control) and [cross-project subscriptions](https://cloud.google.com/pubsub/docs/create-subscription). Runtime metadata identifies only the current Google Cloud project, not another project hosting the resources.

GAX can resolve `ChannelCredentials`, `ICredential`, or `GoogleCredential` from an `IServiceProvider`. [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/application-default-credentials) provides the fallback when no credential is registered.

`HostSettings.ServiceProvider` can be `null` during transport tests. Client construction must therefore work without DI.

## Decision

`PubSubClientFactory` constructs every Google Cloud client used by the transport. The transport does not resolve pre-built clients from DI.

Applications configure supported behavior through `GooglePubSubTransportOptions` and GAX DI registrations. The factory owns resource names and does not expose complete client builders through callbacks.

The factory passes the host's service provider to GAX when available. GAX resolves credentials and client customization from DI. Without a service provider, the factory uses ADC. The transport does not expose a credential property.

`GooglePubSubTransportOptions.ProjectId` identifies the project containing the Pub/Sub resources independently of the credentials. When empty, it falls back to environment variables and Google Cloud runtime metadata.

The factory connects gRPC channel logging to the host's service provider when no gRPC transport adapter is registered. A registered gRPC transport adapter takes precedence.

See [transport configuration](../configuration.md) for binding, project discovery, and client customization.

Implemented in [pull request #15](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/15).

## Consequences

- Administration and high-level clients use the same service endpoint, emulator policy, resource project, and credential resolution path.
- GAX controls credential precedence and token refresh.
- The transport owns client caching and shutdown. It flushes publishers, stops subscription pumps, and releases administration channels it created; SDK-pooled channels remain shared.
- Additional supported client settings may require a transport option. GAX DI registrations provide credential and channel customization without exposing complete builders.
- Connecting channel logging also exposes non-OK gRPC statuses that the transport handles. Applications can adjust the `Grpc.Net.Client` log level as described in [logging](../logging.md#grpc-channel-logging).

## Alternative approaches

### Expose complete client builders through callbacks

Builder callbacks would let applications replace transport-owned resource names, service endpoint selection, and batching settings. They would also expose unsupported SDK features such as message ordering.

### Expose a credential property

A `Credential` property would duplicate GAX credential resolution. It would also put a runtime authentication object on the bindable configuration model.

### Register high-level clients through DI

`AddPublisherClient` and `AddSubscriberClient` each register one singleton for a known resource name. This does not cover publishers discovered during dispatch or subscription pumps added after startup.

### Register administration clients through DI

The transport could resolve pre-built administration clients while continuing to construct high-level clients and support hosts without DI.

Independent registrations could select a different service endpoint or emulator policy. Administration and data clients would then operate against different Pub/Sub services.
