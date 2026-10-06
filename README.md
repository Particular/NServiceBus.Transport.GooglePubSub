# NServiceBus.Transport.GooglePubSub

NServiceBus.Transport.GooglePubSub is the [NServiceBus](https://particular.net/nservicebus) transport for [Google Cloud Pub/Sub](https://cloud.google.com/pubsub/docs).

It is part of the [Particular Service Platform](https://particular.net/service-platform), which includes [NServiceBus](https://particular.net/nservicebus) and tools to build, monitor, and debug distributed systems.

## How to test locally

### Requirements

- [.NET SDK](https://dotnet.microsoft.com/download) matching the version in [global.json](global.json)

### Running the tests

```shell
dotnet test src
```

The tests do not currently require any infrastructure. When tests that need Google Cloud Pub/Sub are added, this section will describe how to run the [Pub/Sub emulator](https://cloud.google.com/pubsub/docs/emulator) locally.
