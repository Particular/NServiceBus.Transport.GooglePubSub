# Configure the Google Pub/Sub transport

Bind `GooglePubSubTransportOptions` to a configuration section, then pass it to the transport constructor:

```csharp
using System;
using Microsoft.Extensions.Configuration;
using NServiceBus;
using Transport.GooglePubSub;

var options = new GooglePubSubTransportOptions();
configuration.GetSection("GooglePubSub").Bind(options);

options.PublishDelay = TimeSpan.FromMilliseconds(25);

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
| `ServiceEndpoint` | `null` | Overrides the standard Pub/Sub service endpoint. |
| `EmulatorDetection` | `EmulatorOrProduction` | Selects the emulator when `PUBSUB_EMULATOR_HOST` is set, or production otherwise. |
| `MaxOutstandingMessages` | `null` | Sets the publish batch message-count threshold; `null` uses the SDK default. |
| `MaxOutstandingBytes` | `null` | Sets the publish batch byte-count threshold; `null` uses the SDK default. |
| `PublishDelay` | `null` | Sets the time before a partial publish batch is flushed; `null` uses the SDK default. |
| `ThrowOnMissingTopicWhenPublishing` | `false` | Throws for missing event topics instead of logging a warning and skipping the publish. |

`Topology` remains a code-based configuration API on the transport. Credentials and Google client customization remain in DI, as described in the [client-construction decision](decisions/2026-10-11-client-construction.md).

## Configuration lifecycle

The options object stays mutable. The transport copies all seven values into immutable internal settings during construction. Later mutations or configuration binding cannot change that transport.

Omitting the constructor argument, or passing `null`, uses the options defaults. Each transport captures its own settings, even when transports share an options object.

Initialization resolves an empty project ID from `GOOGLE_CLOUD_PROJECT`, `GCLOUD_PROJECT`, or Google Cloud runtime metadata, in that order. It fails when no project ID is available.

Administration clients, subscribers, and lazily created publishers use the captured settings. Configuration reload does not reconfigure a running transport; construct a new transport and restart the endpoint to apply changes.

Applications using Microsoft's options services can pass `IOptions<GooglePubSubTransportOptions>.Value` to the constructor. The transport does not require these services or subscribe to `IOptionsMonitor<T>` updates.

The capture boundary applies only to `GooglePubSubTransportOptions`. Configure topology mappings and inherited NServiceBus transport settings before endpoint startup.

See Microsoft's [options pattern guidance](https://learn.microsoft.com/en-us/dotnet/core/extensions/options) and [guidance for library authors](https://learn.microsoft.com/en-us/dotnet/core/extensions/options-library-authors) for binding and DI registration.
