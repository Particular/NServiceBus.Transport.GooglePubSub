# Testing and CI

The CI workflow, `.github/workflows/ci.yml`, runs the three test projects against one Google Cloud project on every build. The projects and the workflow run work concurrently wherever two steps do not depend on each other.

To create that project's resources and the GitHub Actions variables that point the workflow at it, follow [Set up Google Cloud for CI](ci-setup.md).

## Test projects

| Project | Pub/Sub resources |
|---|---|
| `NServiceBus.Transport.GooglePubSub.Tests` | None |
| `NServiceBus.Transport.GooglePubSub.TransportTests` | Named with the project's own prefix |
| `NServiceBus.Transport.GooglePubSub.AcceptanceTests` | Named with the project's own prefix and a prefix for each fixture |

No two projects create resources with the same name, so `Run tests` runs all three at once with `max-parallel: 3` on `Particular/run-tests-action`.

The test projects leave `ServiceEndpoint` unset and use the global Pub/Sub endpoint. [Share one service endpoint between publisher and subscriber clients](decisions/2026-10-15-shared-service-endpoint.md#pin-a-locational-endpoint-for-the-ci-test-projects) explains why CI does not pin a locational endpoint.

## Workflow steps

`Authenticate to Google Cloud` runs as a background step, so it overlaps with `Setup .NET SDK` and `Build`, which need no credentials. The `Wait for Google Cloud authentication` step blocks before `Set up Cloud SDK`, which needs them, and fails the job if authentication failed.

`Checkout` runs before authentication starts. `actions/checkout` cleans the workspace, which would delete the credentials file that authentication writes there.

`Clean up Pub/Sub resources` runs `scripts/Remove-PubSubResources.ps1` with the job's `PUBSUB_TEST_PREFIX`. Every resource a job creates starts with that prefix, including resources named with a fixture prefix, so the script removes all of them.

## Acceptance test fixtures

`AssemblyInfo.cs` sets `[assembly: Parallelizable(ParallelScope.Fixtures)]`. Fixtures run concurrently, and tests within one fixture run one after another. NUnit chooses how many fixtures run at once; the project does not set `LevelOfParallelism`.

The shared acceptance test scenarios reuse endpoint class names such as `Subscriber` and `Publisher` across many fixtures. To keep two running fixtures from using the same resource names, `ConfigureEndpointGooglePubSubTransport.FixturePrefix()` gives each fixture its own prefix: the job prefix, `f`, the 8-character hexadecimal `XxHash32` hash of `TestContext.CurrentContext.Test.ClassName`, and `-`.

- `FixturePrefix()` reads the class name on every call, because it must name the fixture that is running at that moment.
- It depends on `TestContext.CurrentContext` identifying the running fixture from inside the async flow that configures its endpoints, including when a scenario starts several endpoints at once. This relies on .NET's `ExecutionContext` flowing through those tasks.
- An explicit `PublishTo` or `SubscribeTo` topic ID skips `ResourceNamePrefix`. `BaseEventTopic` therefore takes the fixture prefix as a parameter.
- A test that needs the prefix outside `Scenario.Define`, such as `When_subscription_has_dead_letter_topic`, calls `FixturePrefix()` to get the value its endpoints use.

## Pub/Sub quota

All concurrent work shares one project. Pub/Sub allows 100 administrator operations per second, 6,000 per minute, for each project. If `RESOURCE_EXHAUSTED` errors appear, set `[assembly: LevelOfParallelism(n)]` in the acceptance tests or lower `max-parallel`.
