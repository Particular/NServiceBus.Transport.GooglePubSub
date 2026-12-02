# NServiceBus.Transport.GooglePubSub

NServiceBus.Transport.GooglePubSub is the [NServiceBus](https://particular.net/nservicebus) transport for [Google Cloud Pub/Sub](https://cloud.google.com/pubsub/docs). It uses the [Google.Cloud.PubSub.V1](https://www.nuget.org/packages/Google.Cloud.PubSub.V1/) NuGet package.

It is part of the [Particular Service Platform](https://particular.net/service-platform), which includes [NServiceBus](https://particular.net/nservicebus) and tools to build, monitor, and debug distributed systems.

See [Engineering context](docs/README.md) for how the transport works and the decisions behind its design.

## Running tests locally

### Requirements

- [.NET SDK](https://dotnet.microsoft.com/download) matching the version in [global.json](global.json)
- [Google Cloud CLI](https://cloud.google.com/sdk/docs/install)
- [PowerShell 7](https://learn.microsoft.com/powershell/scripting/install/installing-powershell), to run the cleanup script
- A Google Cloud project with the Pub/Sub API enabled, where your account can create and delete topics and subscriptions, set their IAM policies, and read the project's number. The dead-letter topic acceptance test grants roles to Pub/Sub's service account on the resources it creates. Pub/Sub Admin (`roles/pubsub.admin`) and Browser (`roles/browser`) grant these permissions.

### Running the tests

The unit tests do not need any infrastructure:

```shell
dotnet test src/NServiceBus.Transport.GooglePubSub.Tests
```

The transport tests and the acceptance tests run against Google Cloud Pub/Sub and create topics and subscriptions in your project. Run them against Pub/Sub rather than the emulator, because the emulator delivers headers that Pub/Sub drops; see [Message headers](docs/message-headers.md).

1. Sign in the Google Cloud CLI and select your project:

   ```shell
   gcloud init
   ```

2. Create Application Default Credentials for the tests to use:

   ```shell
   gcloud auth application-default login
   ```

3. Set the environment variables the tests read:

   ```powershell
   $env:GOOGLE_CLOUD_PROJECT = gcloud config get-value project
   $env:PUBSUB_TEST_PREFIX = "<your-initials>-"
   ```

4. Run the transport tests:

   ```shell
   dotnet test src/NServiceBus.Transport.GooglePubSub.TransportTests
   ```

5. Run the acceptance tests:

   ```shell
   dotnet test src/NServiceBus.Transport.GooglePubSub.AcceptanceTests
   ```

| Variable | Required | Purpose |
|---|---|---|
| `GOOGLE_CLOUD_PROJECT` | Yes | The project ID the tests create resources in. |
| `PUBSUB_TEST_PREFIX` | No | Prepended to every topic and subscription name, so that separate test runs do not share resources. Must start with a letter. |

### Cleaning up

The transport tests and the acceptance tests do not delete the topics and subscriptions they create. Remove them with [scripts/Remove-PubSubResources.ps1](scripts/Remove-PubSubResources.ps1):

```powershell
./scripts/Remove-PubSubResources.ps1 -Project $env:GOOGLE_CLOUD_PROJECT -Prefix $env:PUBSUB_TEST_PREFIX
```

- `-Prefix` removes only resources whose names contain the prefix.
- `-All` removes every topic and subscription in the project, after a confirmation prompt. Use it only in a project dedicated to testing.
- `-WhatIf` shows the counts that would be removed without removing anything.

The script uses the Google Cloud CLI account from step 1, not Application Default Credentials. When the CLI has no signed-in account, the script reports "Nothing to delete." without removing anything.
