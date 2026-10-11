# Credential resolution: DI only, no transport property

## Context

The transport needs a Google credential for every GCP client it builds. Three mechanisms exist:

1. An explicit `GoogleCredential` set on the transport object itself.
2. A `GoogleCredential` (or `ICredential` / `ChannelCredentials`) registered in the DI container — picked up automatically by GAX's `ClientBuilderBase<T>.BuildAsync(IServiceProvider, CancellationToken)`.
3. Application Default Credentials (ADC): the `GOOGLE_APPLICATION_CREDENTIALS` environment variable, `gcloud auth application-default login`, or the attached service account when running on GCP.

All end users of this transport use the generic host and have a DI container. The transport test framework does not, but test runs always have ADC available (emulator or real project credentials in CI).

## Decision

`GooglePubSubTransport` has no `Credential` property. Users register credentials in DI:

```csharp
services.AddSingleton(GoogleCredential.FromJson(json));
```

`PubSubClientFactory` calls `BuildAsync(IServiceProvider, ct)` when a service provider is available, letting GAX resolve the DI-registered credential. When the service provider is null (transport tests only), `BuildAsync(ct)` is called and ADC applies.

Implemented in pull request #NNN.

## Consequences

- Users follow the standard GAX DI credential pattern, consistent with the rest of the Google Cloud .NET ecosystem.
- The transport object stays free of runtime infrastructure references and can be created and bound from `IConfiguration` without touching credentials.
- Transport tests continue to work via ADC with no code change.
- Users who need different credentials per endpoint register a keyed `GoogleCredential` in DI; NServiceBus Core exposes keyed service support for exactly this.

## Alternative approaches

**`Credential` property on the transport** — rejected. In hosted scenarios it duplicates DI registration. In non-hosted scenarios ADC and `GOOGLE_APPLICATION_CREDENTIALS` already provide the escape hatch. The only remaining use case — a credential materialised from a secrets manager as an in-memory object with no DI container — does not arise in practice because NServiceBus always runs in a hosted context.