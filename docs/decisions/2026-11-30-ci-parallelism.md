# Overlap CI setup and parallelize test execution

## Context

Authenticating to Google Cloud, installing the Cloud SDK, and building the code are independent of
each other. The three test assemblies (`Tests`, `TransportTests`, `AcceptanceTests`) key their
native resource names off their own prefixes, so they do not contend for the same queues, topics, or
subscriptions on the one Pub/Sub project the CI job shares. Within `AcceptanceTests`, the shared
acceptance-test scenarios reuse endpoint class names like `Subscriber`/`Publisher` across many
unrelated fixtures, so two fixtures running at once would otherwise ask for the same native resource
names.

## Decision

- `Authenticate to Google Cloud` runs as a `background: true` step, so it overlaps with `Setup .NET
  SDK` and `Build` - neither needs GCP credentials. A `wait: auth` step before `Set up Cloud SDK`
  (which does need the credentials) blocks until authentication finishes and fails the job there if
  it failed. `Checkout` stays a plain, non-backgrounded step before authentication: `actions/checkout`
  cleans the workspace before checking out, which would delete the credentials file authentication
  writes there if the two ran at the same time or checkout ran second.
- `Run tests` sets `max-parallel: 3` on `Particular/run-tests-action`, one for each test assembly.
  `Tests` touches no infrastructure at all; `TransportTests` and `AcceptanceTests` each build their
  native resource names from their own prefix, so neither collides with the other even running at the
  same time.
- `AcceptanceTests` carries `[assembly: Parallelizable(ParallelScope.Fixtures)]` (`AssemblyInfo.cs`),
  so its fixtures run concurrently with each other; tests within one fixture stay sequential.
  `ConfigureEndpointGooglePubSubTransport` gives every fixture its own prefix segment -
  `{jobPrefix}{fixtureToken}-` - where `fixtureToken` is an 8-hex-character `XxHash32` hash of
  `TestContext.CurrentContext.Test.ClassName`, read fresh on every `Configure` call rather than
  cached, since it must reflect whichever fixture is currently running. `BaseEventTopic`, the one
  place a topic ID is passed to `PublishTo`/`SubscribeTo` directly and so bypasses `ResourceNamePrefix`
  entirely, takes the current fixture's prefix as a parameter rather than being computed once. A test
  that needs the prefix outside `Scenario.Define`, such as `When_subscription_has_dead_letter_topic.cs`,
  calls the public `ConfigureEndpointGooglePubSubTransport.FixturePrefix()` to get the same value
  `Configure` will use for that fixture's endpoints.

## Consequences

- Authentication, Cloud SDK setup, and the build overlap instead of running one after another; the
  three test assemblies, and `AcceptanceTests`' fixtures, run concurrently instead of one at a
  time.
- More topics and subscriptions get created at once: up to 3 concurrent test-assembly processes,
  times however many `AcceptanceTests` fixtures NUnit schedules concurrently (its own default; no
  `[assembly: LevelOfParallelism(n)]` pins it). Pub/Sub's administrator-operation quota is 100
  operations/second (6,000/minute) per project - watch for `RESOURCE_EXHAUSTED`/throttling in CI
  before raising concurrency further. If it appears, pin `[assembly: LevelOfParallelism(n)]` to a
  smaller fixed number, or lower `max-parallel`, rather than leaving it to NUnit's and the action's
  own defaults.
- `FixtureToken()` depends on `TestContext.CurrentContext` correctly identifying the running fixture
  from inside the async flow that configures each of its endpoints, including when a scenario starts
  multiple endpoints concurrently. This relies on .NET's `ExecutionContext` flowing through those
  tasks.
- `scripts/Remove-PubSubResources.ps1` needs no special handling for fixture prefixes: they nest
  inside the per-job `PUBSUB_TEST_PREFIX`, which stays a literal leading substring of every resource
  name a job's fixtures create, so a prefix-filtered cleanup still removes everything the job created.

## Alternative approaches

### Pin NUnit's fixture concurrency explicitly

Left at NUnit's default rather than pinned to a specific worker count. Pinning it well needs real CI
timing data this repository does not yet have, and pinning it high before that data exists risks more
Pub/Sub admin-operation throttling than the benefit is worth.

### A second, unprefixed acceptance-test project

Considered, so some fixtures would keep running with just the plain job-level prefix. Rejected:
`ResourceNamePrefix` is plain string concatenation with one behavior-changing branch -
`string.IsNullOrEmpty(prefix)` - and every acceptance-test fixture already runs with a non-empty
prefix regardless, so a second project would not exercise anything the main one does not.
