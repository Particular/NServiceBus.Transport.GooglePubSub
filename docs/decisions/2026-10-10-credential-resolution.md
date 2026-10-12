# Resolve credentials through dependency injection

## Context

The transport needs credentials for each Google Cloud client. GAX supports two relevant sources:

1. `ClientBuilderBase<T>.BuildAsync(IServiceProvider, CancellationToken)` resolves `ChannelCredentials`, `ICredential`, or `GoogleCredential` from dependency injection (DI).
2. [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/application-default-credentials) resolves credentials from the environment or Google Cloud runtime.

Hosted endpoints provide a service provider. The transport test framework does not always provide one, so client construction must also work without DI.

## Decision

`GooglePubSubTransport` does not expose a credential property. Hosted applications register credentials in DI:

```csharp
services.AddSingleton(GoogleCredential.FromJson(json));
```

`PubSubClientFactory` passes the service provider to GAX when one is available. Without a service provider, GAX uses ADC.

Implemented in [pull request #15](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/15).

## Consequences

- Credentials stay outside configuration binding and the transport object.
- GAX controls credential precedence and token refresh.
- Transport tests and non-hosted callers can use ADC.
- Each endpoint resolves credentials from its NServiceBus service provider.

## Alternative approaches

### Credential property

A `Credential` property would duplicate GAX credential resolution in hosted applications. It would also put a runtime authentication object on a configuration model. ADC covers environments without a service provider.
