# Code review: NServiceBus.Transport.GooglePubSub, second pass

Reviewed on 2026-11-25 at commit `12df898` on `main`. This repeats the review of 2026-11-20 at `e1c860f`, which is in closed pull request #60. Since then, pull requests #57, #58, #59, and #64 have merged.

Three of the four critical defects from the first review are fixed, and this pass confirmed each fix with a test. The fourth, C4, is still in the code: its design is agreed in draft pull request #55, and nothing implements it yet. The transport is therefore still not ready to release.

The fixes to stream reconnection added two new problems, E9 and E10. Both concern the critical error that pull request #64 introduced: one way it never fires during an outage, and one way it fires when nothing is wrong with the endpoint.

No file under `src/` was changed. The temporary tests used for verification were removed.

## How to read this document

Priority and size mean the same as in the first review:

- Critical: breaks or stalls sending or receiving in normal use.
- Essential: affects reliability, operability, or public API that cannot change after 1.0.
- Recommended: improves performance or operability.
- Nice to have: hygiene and small improvements.
- S: up to one day. M: two to five days. L: more than a week, or needs a design decision first.

"Reproduced" means a test showed the behavior. "By code reading" means it follows from the code but was not run. "Inference" means it depends on Pub/Sub service behavior that this review could not test, because the environment had no Google Cloud project.

Findings keep their IDs from the first review. New findings continue each series: E9, E10, R7, R8, and N4.

## Status of the first review's findings

| ID | Finding | Status | Where |
|---|---|---|---|
| C1 | One publish batching option disables the flush timer | Fixed, verified | #64 |
| C2 | A failed publisher build is cached until restart | Fixed, verified | #58 |
| C3 | Reconnect backoff never resets after a healthy stream | Fixed, verified. The fix introduced E9 and R7. | #64 |
| C4 | A message that cannot be mapped is redelivered in a tight loop | Open, reproduced again | Draft #55, ADR only |
| E1 | Persistent receive failures never raise a critical error | Fixed for failures that are fast. See E9 and E10. | #64 |
| E2 | Stopping a pump can throw and skip the drain | Fixed | #64 |
| E3 | Delayed retries probably hold flow-control slots | Open, not measured | None |
| E4 | Each destination opens one gRPC channel per CPU core | Open | None |
| E5 | A queue topic without its subscription loses messages silently | Open, needs a decision | None |
| E6 | Public API names and defaults | Partly fixed. The namespace is open. | #64, and #63 when it merges |
| E7 | Delayed sends and saga timeouts fail at run time | Open, needs a decision | None |
| E8 | Tests do not cover the paths where the defects were | Partly fixed | #58, #64 |
| R1 | A dead stream is not detected for up to 30 minutes | Partly fixed. Keepalives are sent, and replies are not checked. | #64 |
| R2 | One unary RPC for each acknowledgment | Open | None |
| R3 | No warning about incompatible subscription settings | Open | Draft #56 covers the dead-letter policy |
| R4 | A zero lease renewal cap logs a warning for each message | Open | None |
| R5 | `Dispatch` ignores cancellation once the publisher exists | Open | None |
| R6 | Dependency on undocumented NServiceBus internals | Open | None |
| N1 | Build and formatting hygiene | Open, one item fixed | None |
| N2 | Comments exceed the repository's comment rule | Open | None |
| N3 | Small code improvements | Open | None |

Five are fixed, three are partly fixed, and thirteen are open.

How the fixes were verified:

- C1. With only `PublishBatchMaxMessages`, only `PublishBatchMaxBytes`, only `PublishBatchDelay`, or none set, one publish completed within three seconds with one Publish RPC. The setters reject values outside the range that `PublisherClient` accepts.
- C2. The first publisher build for a destination failed once. The second and third sends to that destination succeeded, and the build ran again. A first send with a canceled token failed alone, and the next send succeeded.
- C3. Pull request #64 measured idle streams against Pub/Sub: none ended cleanly, which confirms the inference in the first review. Its tests cover a healthy stream that ends with an exception.
- E2. By code reading, and by the new test `Stop_CompletesWhenStreamFailsWithNonCancellationExceptionDuringStop`.

## Open findings

| ID | Finding | Priority | Size |
|---|---|---|---|
| C4 | A message that cannot be mapped is redelivered in a tight loop | Critical | S to M |
| E9 | New. An attempt that receives nothing for 60 seconds counts as healthy and resets the critical error | Essential | S |
| E10 | New. A deleted event subscription raises a critical error on every running instance | Essential | S to M |
| E3 | Delayed retries probably hold flow-control slots for the whole delay | Essential | S to verify, M to L to fix |
| E4 | Each destination opens one gRPC channel per CPU core | Essential | S |
| E5 | A queue topic without its subscription loses messages silently | Essential | M |
| E6 | The public namespace is `Transport.GooglePubSub` | Essential | S, after a decision |
| E7 | Delayed sends and saga timeouts fail at run time | Essential | S to L |
| E8 | Remaining test gaps | Essential | M |
| R1 | Keepalive replies are not checked, so a dead stream is still not detected | Recommended | S |
| R7 | New. A stream that delivers a response and then fails reconnects with no delay | Recommended | S |
| R8 | New. A failing topic check makes one administration call for each publish | Recommended | S |
| R2 | One unary RPC for each acknowledgment | Recommended | M |
| R3 | No warning about incompatible subscription settings | Recommended | S |
| R4 | A zero lease renewal cap logs a warning for each message | Recommended | S |
| R5 | `Dispatch` ignores cancellation once the publisher exists | Recommended | S |
| R6 | Dependency on undocumented NServiceBus internals | Recommended | S to M |
| N1 | Build and formatting hygiene | Nice to have | S |
| N2 | Comments exceed the repository's comment rule | Nice to have | S |
| N3 | Small code improvements | Nice to have | S |
| N4 | New. Small items in the code that pull request #64 added | Nice to have | S |

## Critical

### C4. A message that cannot be mapped is redelivered in a tight loop

Size: S to M. Evidence: reproduced again on `12df898`.

`MessageProcessor.cs` and `PubSubMessageMapper.cs` have not changed. [`MessageProcessor.Process`](src/NServiceBus.Transport.GooglePubSub/MessageProcessor.cs#L43) still calls `FromPubsubMessage` outside its `try` block. A message whose `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` attribute was `abc` or `999` made `Process` throw, and `onError` was not called. The pump then sets the ack deadline to zero, and Pub/Sub redelivers the message at once until retention expires.

Draft pull request #55 records the agreed handling: catch any exception from `FromPubsubMessage`, move the message to the error queue with the attribute renamed, raise a critical error when the move fails, and retry the move after 10 seconds. It has one approval and no code. This is the only finding that still blocks a release on its own.

## Essential

### E9. An attempt that receives nothing for 60 seconds counts as healthy and resets the critical error

Size: S. Evidence: reproduced with the test fakes. The production trigger is by code reading and was not run against a network.

[`StreamHealth`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L429-L438) treats a stream as healthy when it delivered a response, or when 60 seconds have passed since `StreamHealth` was created. [`PullMessages`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L119) creates it before the stream is opened, so the 60 seconds include the time spent connecting.

In the test, an attempt received nothing for 61 seconds and then failed with `UNAVAILABLE`. The pump logged "ended after becoming healthy, most likely Pub/Sub's periodic close" at `Information`, reconnected after 1 millisecond, logged no warning, and raised no critical error, with the threshold set to 50 milliseconds.

A connection attempt into a network black hole behaves this way. `SocketsHttpHandler.ConnectTimeout` is infinite by default, so the operating system decides when the attempt fails. On Linux that takes about 127 seconds with the default `tcp_syn_retries` of 6. On Windows the default is well under a minute, so Windows is not affected. A stalled TLS handshake or a credential request that takes a minute to time out has the same effect.

During such an outage on Linux, every attempt counts as healthy. The pump does not back off, logs at `Information` that Pub/Sub closed the stream as expected, and resets the circuit breaker each time. The critical error that pull request #64 added for E1 never fires, and the logs point away from the cause.

Google's `SubscriberClient` has a similar rule: 45 seconds from the start of the attempt, and only for `UNAVAILABLE`. It shares part of this weakness. The transport depends on the rule more, because the critical error is its only signal that a subscription has stopped receiving.

Suggested fix:

1. Reset the circuit breaker and log the `Information` entry only when the stream delivered a response. The measurements in the StreamingPull decision record show that a live stream answers a keepalive within 30 seconds.
2. If the time rule stays as a fallback, start the 60 seconds when the initial request has been written, and use it only to skip the backoff.
3. Give the pump a `TimeProvider`, so a test can cover the threshold. Today it is a static 60 seconds, and no test reaches it.

### E10. A deleted event subscription raises a critical error on every running instance

Size: S to M. Evidence: by code reading. That Pub/Sub answers `NOT_FOUND` for a deleted subscription is inference, and the StreamingPull decision record assumes the same.

Every pump has the circuit breaker, including the pumps for event subscriptions. [`IsUnrecoverable`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L424-L425) logs `NotFound` at `Error`, and after two minutes [`ConnectionCircuitBreaker`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L442-L471) raises a critical error. The default critical error action stops the endpoint.

All instances of an endpoint share one subscription on each event topic. `Unsubscribe` on one instance stops that instance's pump and deletes the subscription; see [`docs/topology.md`](docs/topology.md#events). The other instances keep pumping it. Two minutes later each of them raises a critical error. Deleting an event subscription during deployment, while instances of the previous version still run, has the same result.

Before pull request #64 these instances logged a warning every 30 seconds without end. The first review asked for a critical error in E1 and did not separate the input queue from event subscriptions.

Core's [infrastructure setup contract](https://github.com/Particular/NServiceBus/blob/master/docs/infrastructure-setup.md#subscriptions) says a transport must treat the native subscriptions that exist for an endpoint as authoritative. An event subscription that no longer exists is a subscription that was removed.

Suggested fix: when the pump for an event subscription gets `NotFound`, stop that pump, remove the subscription from the receiver's set, and log a warning. Keep the critical error for the input queue.

### E3. Delayed retries probably hold flow-control slots for the whole delay

Size: S to verify, M to L to fix. Evidence: inference. Unchanged since the first review.

The pump still opens each stream with [`MaxOutstandingMessages = maxConcurrency`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L182-L189), and a delayed retry still sets an ack deadline of up to 600 seconds without acknowledging. If Pub/Sub counts such a message as outstanding, a few failing messages stop delivery from the subscription for the length of the delay.

Pull request #64 states that this needs a measurement. The delivery attempt measurements for draft pull request #56 used unary `Pull` with one subscriber, so they do not cover flow control. The next measurement run against Google Cloud can settle both: use `StreamingPull` with a concurrency of 2, send two messages that fail into a 30-second delayed retry and one that succeeds, and record when the third arrives.

### E4. Each destination opens one gRPC channel per CPU core

Size: S. Evidence: by reading the SDK source. Unchanged.

[`CreatePublisherClientAsync`](src/NServiceBus.Transport.GooglePubSub/PubSubClientFactory.cs#L177-L193) does not set `ClientCount`, so each `PublisherClient` creates `Environment.ProcessorCount` channels. `DestinationPublisher` keeps one client for each destination. On a 16-core host that sends to 20 destinations, that is up to 320 connections. Set `ClientCount` to a small number, or share the underlying clients across destinations.

### E5. A queue topic without its subscription loses messages silently

Size: M. Needs a decision. Unchanged.

[`CreateQueue`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportInfrastructure.cs#L126-L130) still creates the topic and then the subscription, and a sender cannot tell whether the subscription exists. Pull requests #58 and #63 make a missing event topic an error on both sides. Sending to a queue whose subscription is missing remains the one path where a message disappears without an error.

### E6. The public namespace is `Transport.GooglePubSub`

Size: S, after a decision. Unchanged for the namespace.

Pull request #64 renamed the batching options to `PublishBatchMaxMessages`, `PublishBatchMaxBytes`, and `PublishBatchDelay`. It changed the `EmulatorDetection` default to `ProductionOnly` and added a startup warning. It kept the `Google.Api.Gax` type in the public API and gave the reason.

The namespace is the remaining item. The package and assembly are `NServiceBus.Transport.GooglePubSub`, the public types are in `Transport.GooglePubSub`, and the test projects still need `using global::Transport.GooglePubSub;`. No record of a decision exists. Pull request #63, approved and not yet merged, removes `ThrowOnMissingTopicWhenPublishing`, so the options class is still changing. Settle the namespace in the same period.

### E7. Delayed sends and saga timeouts fail at run time

Size: S for a startup check and documentation, L for the feature. Needs a decision. Unchanged.

An endpoint with a saga timeout starts normally and throws `NotSupportedException` the first time a saga requests one. `Package-README.md` still does not mention the limit.

### E8. Remaining test gaps

Size: M. Evidence: by reading the tests.

The unit test count went from 202 to 249. Pull requests #58 and #64 closed these gaps from the first review:

- `DispatcherTests` now sends through `Dispatch` with a recording `CallInvoker`. It covers the topic check, a failed publisher build, and a canceled caller.
- `PubSubClientFactoryTests` checks that a publish completes for each combination of batching options.
- `SubscriptionPumpTests` covers a failed stream, the backoff, the reset after a healthy stream, keepalives, the critical error, and a failure during stop.

These remain:

- Time. The pump still reads the system clock, and the health threshold, the backoff limit, and the lease renewal interval are fixed values. No test reaches the 60-second health rule, which is where E9 is. The lease renewal cap and a failed renewal are also untested.
- Dispatcher. No test covers a plain send, the destination prefix that the dispatcher applies to it, or `ShutdownAsync`. Pull request #64 notes that its fix to `ShutdownPublisherAsync` has no automated test.
- Malformed input. Tests for an unreadable message wait for the implementation of #55.
- Acceptance tests. The project still removes `Routing\When_publishing.cs` and `Outbox\When_publishing_with_outbox.cs`, which are core's main native publish tests.
- Scenarios against Pub/Sub: two instances of one endpoint, a message near 10 MB, a black-holed connection, and a throughput benchmark.

## Recommended

### R1. Keepalive replies are not checked, so a dead stream is still not detected

Size: S, down from M. Evidence: by code reading. The StreamingPull decision record states this limit.

The pump now sets `ProtocolVersion = 1` and writes an empty request every 30 seconds, and the service answers each one. This keeps idle streams open. [`SendKeepAlives`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L217-L234) only writes. A connection that drops without a reset still leaves the pump waiting until the call fails or reaches its 30-minute expiration.

A reply now arrives at least every 30 seconds on a working stream, so detection is a small step: when no response arrives within a set time after a keepalive, cancel the stream and reconnect. Google's `SubscriberClient` uses 15 seconds.

### R7. A stream that delivers a response and then fails reconnects with no delay

Size: S. Evidence: reproduced with the test fakes. This review has no confirmed production trigger.

When a stream delivered any response, [`PullMessages`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L138-L145) sets the backoff to zero. If each new stream delivers one response and then fails, the pump reconnects in a loop with no delay and logs an `Information` entry with the exception each time. In the test, with a keepalive reply followed by a failure on every stream, the pump opened 51,850 streams in two seconds. Against Pub/Sub the network round trip limits the rate.

Google's `SubscriberClient` resets its retry state on a response, and it still waits its initial backoff of 0.5 seconds after the failure, unless the stream lasted 45 seconds and ended with `UNAVAILABLE`.

Suggested fix: keep a minimum delay after any exception, unless the stream stayed open longer than a threshold. Let the delay grow when streams keep failing soon after they open.

### R8. A failing topic check makes one administration call for each publish

Size: S. Evidence: by code reading. The decision record states the behavior.

With installers enabled, [`DestinationPublisher.CreateTopicIfMissing`](src/NServiceBus.Transport.GooglePubSub/DestinationPublisher.cs#L41-L63) records a topic only when the check succeeds. When `GetTopic` fails, for example because the identity lacks `pubsub.topics.get`, every publish repeats the call and fails. The decision record accepts that a failed check fails the publish. The cost it does not mention is the administration quota, which the whole project shares. A short wait before the next attempt after a failure would limit it.

### R2 to R6. Unchanged

- R2. [`Complete`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L308-L337) still sends one `Acknowledge` or `ModifyAckDeadline` call for each message inside the concurrency slot. No throughput benchmark exists.
- R3. [`BuildAndStartPump`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageReceiver.cs#L175-L191) still uses only the retention of the `Subscription` it reads. Draft #56 adds the dead-letter policy. A retry policy, message ordering, exactly-once delivery, a filter, and a push or export target still cause no warning.
- R4. With `MaxAutoLeaseRenewalDuration = TimeSpan.Zero`, [`DueAckIds`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L362-L387) still logs the renewal cap warning for each message in flight at a tick.
- R5. `PublisherClient.PublishAsync` still takes no token, so a canceled `Send` waits up to 60 seconds for the publish.
- R6. The contract tests pass on NServiceBus 10.2.10. Draft #56 would read a third undocumented settings key, for immediate retries.

## Nice to have

### N1. Build and formatting hygiene

- [`NServiceBus.Transport.GooglePubSub.TransportTests.csproj`](src/NServiceBus.Transport.GooglePubSub.TransportTests/NServiceBus.Transport.GooglePubSub.TransportTests.csproj#L33-L39) still contains two absolute `D:\Code\Particular\...` paths.
- The unit test project still references NUnit 5.0.0, and the other two reference 4.6.1.
- `dotnet format --verify-no-changes` reports a final newline in eight repository files, down from nine: `PubSubEventTopology.cs`, `PubSubResourceName.cs`, `ResourceNamePrefixer.cs`, `GooglePubSubTransportInfrastructureTests.cs`, `PubSubEventTopologyTests.cs`, `ResourceNamePrefixerTests.cs`, `TransportTestsConfiguration.cs`, and `When_sending_headers_exceeding_attribute_limits.cs`.
- Five files still start with a UTF-8 byte order mark, and the main project file still mixes tabs and trailing spaces on lines 15 to 16.
- `AGENTS.md` still refers to `docs/guidelines/` and `.agents/skills/`, which do not exist.

### N2. Comments exceed the repository's comment rule

The comments listed in the first review are unchanged, and the `TODO` at [`MessageProcessor.cs` line 23](src/NServiceBus.Transport.GooglePubSub/MessageProcessor.cs#L23) remains. Pull request #64 added three more that run past two lines or join clauses with a dash:

- [`SubscriptionPump.cs` lines 130 to 131](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L130-L131)
- [`SubscriptionPump.cs` lines 444 to 446](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L444-L446)
- [`GooglePubSubTransportInfrastructure.cs` lines 134 to 141](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportInfrastructure.cs#L134-L141)

### N3. Small code improvements

All items from the first review remain:

- `PubSubResourceName` uses `$` where `\z` is meant.
- `GooglePubSubTransport.ResolveProjectIdAsync` throws `System.Exception`.
- `ToPubsubMessage` copies the body where it could wrap it.
- The pump measures time with `DateTimeOffset.UtcNow`. `StreamHealth` and the circuit breaker now do the same.
- The dispatcher accepts a `Dispatch` after `ShutdownAsync` and builds a client that is never shut down.
- The stream sets no `MaxOutstandingBytes`.
- A message whose body and fault headers exceed 10,000,000 bytes cannot be moved to the error queue.

### N4. Small items in the code that pull request #64 added

- The two-minute threshold for the critical error is a constant in `ConnectionCircuitBreaker`. The StreamingPull decision record calls it `CriticalErrorThreshold`, and no such name exists in the code. Other Particular transports let users set the equivalent time.
- The remark on [`ServiceEndpoint`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportOptions.cs#L115-L118) says `EmulatorDetection` takes precedence when `PUBSUB_EMULATOR_HOST` is set. With the new default of `ProductionOnly`, the variable is ignored.
- `IsUnrecoverable` lists three statuses. `Unauthenticated`, `InvalidArgument`, and `Unimplemented` do not recover by retrying either. The list affects only the log level.

## Open pull requests

Five pull requests were open on 2026-11-25, including #60, which this review replaces.

| Pull request | State | Relation to this review |
|---|---|---|
| #63 Throw on a missing event topic and remove `ThrowOnMissingTopicWhenPublishing` | Approved. Checks passed. | No concerns. It changes the public options, which bears on E6. R8 applies to it unchanged. |
| #56 Propose honoring a dead-letter topic configured on a subscription | Draft ADR, approved | Covers the dead-letter part of R3. Two points below. |
| #55 Propose moving messages the receiver cannot read to the error queue | Draft ADR, one approval | The agreed design for C4. One point below. |
| #23 Migrate release process to GitHub actions (main) | Draft, generated | No overlap. Unchanged since the first review. |

Both ADRs were reworked after the first review, and they now include the points it raised: #55 catches any exception from the mapper, raises a critical error when the move fails, and uses the error queue whether or not a dead-letter policy exists. #56 keeps immediate retries as nacks and records measurements against Google Cloud.

Points on #56:

- The ADR notes that a nack during a stop uses a delivery attempt, and advises users who stop endpoints often to raise `MaxDeliveryAttempts`. `ChangeConcurrency` also stops every pump and nacks each message that waits for a slot. Core calls it when consecutive failures start rate limiting and again when rate limiting ends, so these nacks happen without anyone stopping the endpoint. Name this case in the ADR, or keep waiting messages across a concurrency change.
- Its measurements used unary `Pull` with one subscriber. The transport receives with `StreamingPull`. Repeat the count measurements over `StreamingPull`, and add the flow-control measurement for E3 to the same run.

Point on #55:

- The description still says that with a dead-letter policy the receiver nacks the message and lets Pub/Sub forward it. The ADR now moves the message to the error queue in every case. Update the description before the pull request merges, because `AGENTS.md` makes the pull request the record for the decision.

## Areas reviewed with no findings

- The publish batching fix, including the validation in the option setters.
- `DestinationPublisher`: a failed or canceled build or topic check is not recorded, a caller's cancellation affects only that caller, and builds for one destination run one at a time.
- The read-before-create topic check, which pull request #58 based on a measured permission order.
- `Stop` and `Shutdown`, which now run their remaining steps in `finally` blocks.
- The keepalive loop: it starts after the initial write, stops with the stream, and a failed write ends it without affecting the read.
- The emulator default and the startup log.
- The files that did not change since `e1c860f`. The findings on them stand as written above, and the areas the first review cleared were not reviewed again.

## Records consulted and limits of this review

Read:

- Every source file that changed since `e1c860f`, in full, and the documentation changes in `docs/`.
- The description of pull request #64 and its review summary, and the commits of #58.
- The descriptions of open pull requests #55, #56, and #63, the full diff of #63, the two draft ADRs on their branches, and the delivery attempt appendix of #56.
- The changes to `SubscriptionPumpTests`. The other test changes were surveyed by test name.
- Google's `SubscriberClientImpl` at tag 3.40.0, for its retry timings.

Run:

- The unit test project on a Release build: 249 passed.
- `dotnet format --verify-no-changes` on the solution.
- Temporary tests for C1, C2, C4, E9, and R7, since removed. The E9 test waits 61 seconds, which is why it is not suggested as a permanent test without a `TimeProvider`.

Not done:

- Nothing was run against Pub/Sub or the emulator. E3, E10, and the production trigger for E9 rest on that.
- The transport tests and acceptance tests were not run. They create resources in a Google Cloud project.
- The feedback on the gcp-pubsub skill is not repeated. It is in the first review, in pull request #60.
- No private context was available. `PARTICULAR_CONTEXT_ROOT` is not set in this environment.
