# Code review: NServiceBus.Transport.GooglePubSub, final pass

Reviewed on 2026-12-02 at commit `f8ffeec` on `main`. This is the third review. The first covered `e1c860f` and is in closed pull request #60. The second covered `12df898` and is in pull request #65, which this one replaces.

The transport is close, and the answer today is no-go. Every defect that the first two reviews called critical is fixed, and so are the two essential findings from the second review. One finding that both reviews carried as an inference is now measured against Pub/Sub and confirmed: a message in a delayed retry keeps its flow-control slot, so a few failing messages stop delivery from a subscription for a minute or more. That is the one code change this review asks for before release. Two decisions and one documentation gap also remain.

This pass ran the transport and acceptance tests against Pub/Sub for the first time in these reviews, and measured three behaviors that earlier passes could only infer. No file under `src/` or `docs/` was changed. Temporary tests and cloud resources were removed.

## How to read this document

Priority and size mean the same as before:

- Critical: breaks or stalls sending or receiving in normal use.
- Essential: affects reliability, operability, or public API that cannot change after 1.0.
- Recommended: improves performance or operability.
- Nice to have: hygiene and small improvements.
- S: up to one day. M: two to five days. L: more than a week, or needs a design decision first.

Evidence labels:

- Reproduced: a test or a measurement showed the behavior.
- By code reading: it follows from the code and was not run.
- Inference: it depends on service behavior that this review did not test.

Findings keep their IDs from the earlier reviews. New findings continue each series: E11, R9, and N5.

## Release decision

No-go today. Go once the three blockers below are closed.

Blockers:

1. E3, flow control. Change the stream's flow-control limit so that messages in delayed retry do not stop delivery, or accept the behavior on record and publish the limitation below. This review recommends the change. Size S to M.
2. E6, namespace. Decide whether the public types stay in `Transport.GooglePubSub`. It cannot change after 1.0. Size S.
3. E7, documentation. State in `Package-README.md` and the user documentation that delayed delivery and saga timeouts are not supported. Size S.

Fix before release if time allows, otherwise ship as a known limitation:

- E11. A receiver whose clock runs ahead of Pub/Sub discards messages with `TimeToBeReceived` early.
- E4. Each destination opens one gRPC channel per CPU core.
- E5. A queue topic without its subscription drops messages without an error.

Known limitations, with suggested wording for the release notes:

- Delayed delivery. "The transport does not support delayed delivery. Sending a message with a delay, and requesting a saga timeout, throw `NotSupportedException` when the message is sent. Delayed retries are supported for delays of up to 600 seconds."
- Retry counts. "Retry counts are kept in memory for each endpoint instance. When an endpoint is scaled out or restarts, a failing message can get more retries than configured."
- Polymorphic events. "Each event type has its own topic. To receive an event through a base class or interface, map it with `Topology.SubscribeTo<TEvent, TConcrete>()`. Publishing an interface or abstract type requires `Topology.Publishes<TEvent>()` or `Topology.PublishTo<TEvent>()`."
- Dead-letter topics. "A dead-letter topic on a subscription is supported when `MaxDeliveryAttempts` is at least (1 + immediate retries) × (1 + delayed retries), 24 with the default recoverability policy. With a lower value, failing messages reach the error queue with fewer retries than configured."
- Exactly-once delivery. "Subscriptions with exactly-once delivery or message ordering are not supported."
- E5, if it ships as is. "A queue is a topic and a subscription with the same name. When the subscription does not exist, Pub/Sub accepts messages sent to the queue and discards them without an error. Create both resources during deployment, or enable installers on the receiving endpoint."
- E11, if it ships as is. "`TimeToBeReceived` is checked against the receiving machine's clock. Keep endpoint clocks synchronized. A receiver whose clock is ahead of Google's discards messages earlier than configured."
- E3, if it ships as is. "A message waiting for a delayed retry counts toward the receive limit of its subscription. When as many messages as the endpoint's concurrency limit are waiting for a delayed retry, the endpoint receives no other messages from that queue until one of them completes."
- E4, if it ships as is. "The transport opens one connection per processor core for each destination it sends to."

## Status of the second review's findings

| ID | Finding | Status | Where |
|---|---|---|---|
| C4 | A message that cannot be mapped is redelivered in a tight loop | Fixed, verified | #55 |
| E9 | An attempt that receives nothing for 60 seconds counts as healthy | Fixed | #66 |
| E10 | A deleted event subscription raises a critical error on every instance | Fixed | #69 |
| E3 | Delayed retries hold flow-control slots | Open. Measured and confirmed in this pass. Now Critical. | None |
| E4 | One gRPC channel per CPU core for each destination | Open | None |
| E5 | A queue topic without its subscription loses messages silently | Open, needs a decision | None |
| E6 | The public namespace is `Transport.GooglePubSub` | Open, needs a decision | None |
| E7 | Delayed sends and saga timeouts fail at run time | Open | None |
| E8 | Test gaps | Partly fixed | #55, #56, #66, #69 |
| R1 | A dead stream is not detected | Fixed for the stream. See R9 for the connection. | #66 |
| R7 | A stream that delivers a response and then fails reconnects with no delay | Open, reproduced again | None |
| R8 | A failing topic check makes one administration call for each publish | Open | None |
| R2 | One unary RPC for each acknowledgment | Open | None |
| R3 | No warning about incompatible subscription settings | Partly fixed. The dead-letter policy is checked. | #56 |
| R4 | A zero lease renewal cap logs a warning for each message | Open, reproduced again | None |
| R5 | `Dispatch` ignores cancellation once the publisher exists | Open | None |
| R6 | Dependency on undocumented NServiceBus internals | Open, and wider | #56 added a third key |
| N1 | Build and formatting hygiene | Partly fixed | #56 |
| N2 | Comments exceed the repository's comment rule | Open, and more of them | None |
| N3 | Small code improvements | Open | None |
| N4 | Small items in the code that #64 added | One of three fixed | #69 |

How the fixes were verified:

- C4. Messages whose overflow length was `abc`, `999`, or `-1`, whose overflow JSON was `null`, and whose overflow JSON had a number as a value were each moved to the error queue once. `onMessage` and `onError` were not called, the attribute was renamed, and `NServiceBus.FailedQ` was set. When the move failed, the processor raised a critical error and asked for redelivery after 10 seconds.
- E9. By code reading: `StreamHealth` no longer has a time rule, and the silence timer starts only after the initial request is written. The team's `SlowFailingConnectionAttempt_CountsAsFailure` covers it with a fake clock.
- E10. By code reading, and by the tests that pull request #69 added. A pump for an event subscription retries `NotFound` for the grace period, then stops and is forgotten. The input queue still raises the critical error.
- R1. By code reading, and by `SilentStream_IsClosedAfterSilenceTimeout_BacksOffAndLogsWarning`. The measurement below shows that Pub/Sub keeps answering keepalives while the stream is at its flow-control limit, so busy handlers do not make a stream look silent.

## Measurements against Pub/Sub

All measurements used the project in `GOOGLE_CLOUD_PROJECT`, Application Default Credentials, and resources named with the prefix `cr3-`. They ran from one Windows workstation on 2026-12-02.

### Flow control and delayed retries

Method: a console program opened one `StreamingPull` stream as the pump does, with `MaxOutstandingMessages = 2`, `ProtocolVersion = 1`, and unary `ModifyAckDeadline` calls. It left messages M1 and M2 unacknowledged, published M3, and then set the ack deadline of M1 to 30 seconds, as a delayed retry does. It ran twice.

| Step | Run 1 | Run 2 |
|---|---|---|
| M2 published while one slot was free | Arrived after 0.6 s | Arrived after 0.7 s |
| M3 published while both slots were used | Not delivered in 10 s | Not delivered in 10 s |
| Keepalive requests while both slots were used | Answered within 0.1 s | Answered within 0.1 s |
| `ModifyAckDeadline(M1, 30 s)` | M3 not delivered in the next 20 s | M3 not delivered in the next 20 s |
| M1 redelivered | 44.5 s after the call, before M3 | 44.4 s after the call, before M3 |
| `ModifyAckDeadline(M2, 0)`, a nack | M3 arrived 0.1 s later | M3 arrived within 0.1 s |

Findings:

- A message whose ack deadline was extended still counts toward `MaxOutstandingMessages`. Only an acknowledgment or a nack freed the slot for another message.
- When the extended deadline expired, Pub/Sub redelivered the same message into the freed slot before the waiting message.
- A 30-second delay took about 44 seconds on a stream at its limit. The delayed retries decision record measured 5.7 and 10.7 seconds for 5 and 10 seconds, on a stream that was not at its limit.
- Pub/Sub answers keepalives while the stream is at its limit.
- The limit is not strict. At the end of run 1 the stream delivered two more messages while two were outstanding.

### Clock offset and `TimeToBeReceived`

Method: the program published eight messages and compared the local clock before and after each publish call with the `PublishTime` that Pub/Sub assigned.

- The local clock was between 1.70 and 1.89 seconds ahead of Pub/Sub in all eight samples. The Windows time service on this workstation reported that it was not synchronized.
- A unary gRPC response from Pub/Sub carries a `date` header, and GAX exposes it through `CallSettings.FromResponseMetadataHandler`. It read 2.0 seconds behind the local clock, at one-second resolution.

### Test runs

| Suite | Result |
|---|---|
| Unit tests, Release build | 331 passed |
| Acceptance tests against Pub/Sub | 158 total: 131 passed, 22 skipped, 5 failed |
| Transport tests against Pub/Sub | 111 total: 58 passed, 53 skipped, 0 failed |

The five acceptance failures:

- Two are E11. `Should_not_honor_TimeToBeReceived_for_error_message` and `Should_not_honor_TimeToBeReceived_for_audit_message` send a message with a `TimeToBeReceived` of 3 seconds. The endpoint received it about 2 seconds later and logged "Discarding message ... because its TimeToBeReceived of 00:00:03 had already expired when it was received".
- Three are time limits in core's tests. `When_publishing_an_event_implementing_two_unrelated_interfaces` and `When_publishing_using_base_type` have a 20-second `CancelAfter`, and `When_receiving_a_message_not_found_in_the_outbox` ended at 19.8 seconds. Starting two endpoints with installers took about 14 seconds in this run. Pull request #56 reports the same two publishing failures on a workstation. The acceptance and transport suites ran at the same time here, which adds administration calls.

The skipped transport tests are for transaction modes that the transport does not support. CI passed on `main` at `f8ffeec`, including the five tests that failed here.

## Open findings

| ID | Finding | Priority | Size |
|---|---|---|---|
| E3 | Messages in delayed retry stop delivery from their subscription | Critical | S to M |
| E11 | New. A receiver clock that runs ahead discards `TimeToBeReceived` messages early | Essential | S to M |
| E4 | One gRPC channel per CPU core for each destination | Essential | S |
| E5 | A queue topic without its subscription loses messages silently | Essential | M |
| E6 | The public namespace is `Transport.GooglePubSub` | Essential | S, after a decision |
| E7 | Delayed sends and saga timeouts fail at run time, and the package does not say so | Essential | S |
| E8 | Remaining test gaps | Essential | M |
| R9 | New. A dead connection can be reused after a silent stream, and ends in a critical error | Recommended | S to M |
| R7 | A stream that delivers a response and then fails reconnects with no delay | Recommended | S |
| R8 | A failing topic check makes one administration call for each publish | Recommended | S |
| R2 | One unary RPC for each acknowledgment | Recommended | M |
| R3 | No warning about subscription settings other than the dead-letter policy | Recommended | S |
| R4 | A zero lease renewal cap logs a warning for each message | Recommended | S |
| R5 | `Dispatch` ignores cancellation once the publisher exists | Recommended | S |
| R6 | Dependency on undocumented NServiceBus internals | Recommended | S to M |
| N1 | Build and formatting hygiene | Nice to have | S |
| N2 | Comments exceed the repository's comment rule | Nice to have | S |
| N3 | Small code improvements | Nice to have | S |
| N4 | Small items in the reconnect code | Nice to have | S |
| N5 | New. Small items in the code merged since the second review | Nice to have | S |

## Critical

### E3. Messages in delayed retry stop delivery from their subscription

Size: S to M. Evidence: reproduced against Pub/Sub, twice, with the same calls the pump makes. Not run through an endpoint.

The pump opens each stream with [`MaxOutstandingMessages = maxConcurrency`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L258-L265). A delayed retry sets the message's ack deadline to the delay and neither acknowledges nor nacks it; see [`MessageProcessor.Process`](src/NServiceBus.Transport.GooglePubSub/MessageProcessor.cs#L132-L136). The measurement above shows that such a message keeps its place under the limit, and that Pub/Sub hands the slot back to the same message when the delay ends.

The default concurrency is `max(2, processor count)`. With the default recoverability policy, a failing message waits 10, 20, and 30 seconds in delayed retries, so it holds one slot for at least 60 seconds. When as many messages as the concurrency limit are failing, the endpoint receives nothing else from that subscription until they reach the error queue. Healthy message types on the same queue wait behind them.

A steady trickle is enough. On an 8-core host, eight failing messages a minute keep all eight slots held by messages in delayed retry. A custom policy with delays of up to 600 seconds holds them for longer.

Other Particular transports move a delayed retry out of the queue, so this behavior will surprise users. The first two reviews listed it as an inference. The [delayed retries decision record](docs/decisions/2026-10-15-delayed-retries-ack-deadline.md) does not discuss flow control.

Suggested fix: set the flow-control limit well above the concurrency limit. The pump already gates handlers with the shared `SemaphoreSlim` and renews the lease of a message that waits for a slot, so a larger limit does not raise concurrency. It does mean that an instance holds more undelivered messages, which other instances cannot take, and uses more memory, so set `MaxOutstandingBytes` as well. Record the chosen limit, the measurement, and the trade-off in the decision record, and add a transport test with a concurrency of 2, two messages in delayed retry, and one that succeeds.

## Essential

### E11. A receiver clock that runs ahead discards `TimeToBeReceived` messages early

Size: S to warn, M to correct. Evidence: reproduced. Two core acceptance tests failed on this workstation, and the clock offset was measured.

[`MessageProcessor.IsExpired`](src/NServiceBus.Transport.GooglePubSub/MessageProcessor.cs#L160-L173) compares the receiver's clock with the publish time that Pub/Sub assigned. This workstation's clock was 1.7 to 1.9 seconds ahead, so a message with a `TimeToBeReceived` of 3 seconds was discarded about 2 seconds after it was sent. The discard is logged at `Information`.

The effect equals the offset. On a host that synchronizes its clock, it is milliseconds. On a host that does not, it can be minutes, and then every message with a shorter `TimeToBeReceived` is discarded on arrival. The heartbeat messages that endpoints send to ServiceControl are an example of messages with a short `TimeToBeReceived`.

The [decision record](docs/decisions/2026-10-30-time-to-be-received.md) accepts the lack of correction and says to revisit it if clock drift turns out to matter. It rejected a correction because a server time was not known to be available over gRPC. The new evidence is the measurement above: an unsynchronized workstation is enough to fail two core tests, and unary responses carry a `date` header that GAX exposes.

Suggested fix:

1. Read the `date` header from unary calls the receiver already makes, such as `Acknowledge`, and keep an estimate of the offset.
2. Log a warning when the offset exceeds a few seconds.
3. Subtract the offset in `IsExpired`, through the `TimeProvider` seam the decision record describes. The header has one-second resolution, so correct only an offset larger than that.

### E4. One gRPC channel per CPU core for each destination

Size: S. Evidence: by reading the SDK source. Not measured. Unchanged.

[`CreatePublisherClientAsync`](src/NServiceBus.Transport.GooglePubSub/PubSubClientFactory.cs#L177-L193) does not set `ClientCount`, so each `PublisherClient` creates `Environment.ProcessorCount` channels, and [`DestinationPublisher`](src/NServiceBus.Transport.GooglePubSub/DestinationPublisher.cs) keeps one client for each destination. A 16-core host that sends to 20 destinations can open 320 connections. Set `ClientCount` to a small number, or share the underlying clients across destinations.

### E5. A queue topic without its subscription loses messages silently

Size: M. Needs a decision. Unchanged.

[`CreateQueue`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportInfrastructure.cs#L141-L145) creates the topic and then the subscription, and a sender cannot tell whether the subscription exists. Since the first review, the team made a missing event topic an error for publishers and subscribers, and made publishing an unmapped interface an error. Sending to a queue whose subscription is missing is now the only path found where a message disappears without an error on either side.

Either check for the subscription on the first send to each queue, or record why not in an ADR and publish the limitation from the release decision.

### E6. The public namespace is `Transport.GooglePubSub`

Size: S, after a decision. Unchanged.

The [public API](src/NServiceBus.Transport.GooglePubSub.Tests/ApprovalFiles/APIApprovals.Approve.approved.txt) is otherwise settled: one transport class, nine options, and seven topology methods. The package and assembly are `NServiceBus.Transport.GooglePubSub`, and the types are in `Transport.GooglePubSub`. Other Particular transports put the transport class in `NServiceBus`. Code inside any `NServiceBus.*` namespace must write `global::Transport.GooglePubSub`, as the test projects do. No decision is recorded in `docs/`.

### E7. Delayed sends and saga timeouts fail at run time, and the package does not say so

Size: S. Unchanged.

An endpoint with a saga timeout starts normally and throws `NotSupportedException` when the saga first requests one. `Package-README.md` is the standard text and mentions sagas as a feature. State the limit there and in the user documentation, with the wording from the release decision. A startup failure for endpoints that have saga timeouts would be better, if core's saga metadata allows it.

### E8. Remaining test gaps

Size: M. Evidence: by reading the tests and from the runs above.

The unit tests grew from 249 to 331. `SubscriptionPump` takes a `TimeProvider`, and the stream health, silence, and grace period tests use a fake clock. Unreadable messages and the dead-letter policy have their own tests, including an acceptance test against Pub/Sub.

These gaps remain:

- Flow control. No test has more failing messages than slots, which is where E3 is.
- Core's time limits. Three core acceptance tests fail on a workstation against 20-second limits, and `Routing\When_publishing.cs` and `Outbox\When_publishing_with_outbox.cs` are still removed for the same reason. Endpoint startup with installers takes about 14 seconds. Replace these tests with local copies that allow more time, as the transport tests do for two files.
- Lease renewal. It still uses the system clock and a real five-second timer, so the renewal cap and a failed renewal are untested. `Stop_NacksMessageWaitingForSlotOnlyAfterRenewalInProgressCompletes` still waits up to 15 seconds for a tick.
- Dispatcher. No test covers a plain send, the destination prefix on it, or `ShutdownAsync`.
- Scenarios against Pub/Sub: two instances of one endpoint, a message near 10 MB, and a throughput benchmark. The StreamingPull decision record still lists the benchmark as follow-up.
- The transport tests keep a local copy of `NServiceBusTransportTest.cs` with the note "Revisit before releasing 1.0".

## Recommended

### R9. A dead connection can be reused after a silent stream, and ends in a critical error

Size: S to M. Evidence: by code reading. Pull request #66 lists it as not covered and not measured.

The pump now cancels a stream that receives nothing for 45 seconds. The channel sends no HTTP/2 keepalive pings, because GAX's `GrpcNetClientAdapter` ignores `KeepAliveTime` and [`PubSubClientFactory`](src/NServiceBus.Transport.GooglePubSub/PubSubClientFactory.cs#L215-L224) sets no handler. When the connection itself is dead, the next stream opens on the same connection, its initial write is buffered, and it goes silent again. On Linux the kernel can take 15 minutes to give up on the connection. After two minutes of silent streams the pump raises a critical error, which by default stops the endpoint. Acknowledgments on the same connection wait for their 60-second timeout in the meantime.

A critical error is better than the silent wait it replaced. A new connection would have worked at once. Set `SocketsHttpHandler.KeepAlivePingDelay` and `KeepAlivePingTimeout` on the channel, so the client closes a dead connection within seconds.

### R7. A stream that delivers a response and then fails reconnects with no delay

Size: S. Evidence: reproduced again with the test fakes. No confirmed production trigger.

When a stream delivered any response, [`PullMessages`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L191-L214) reconnects at once. With a keepalive reply followed by a failure on every stream, the pump opened 58,447 streams in two seconds and logged one `Information` entry with an exception for each. Google's `SubscriberClient` still waits 0.5 seconds after such a failure. Keep a minimum delay after any exception unless the stream stayed open for some time.

### R8. A failing topic check makes one administration call for each publish

Size: S. Evidence: by code reading. Unchanged.

With installers enabled, [`DestinationPublisher.CreateTopicIfMissing`](src/NServiceBus.Transport.GooglePubSub/DestinationPublisher.cs#L41-L63) records a topic only when the check succeeds. While `GetTopic` fails, every publish repeats it and draws on the project's administration quota. Wait a short time before the next attempt after a failure.

### R2 to R6. Unchanged

- R2. [`Complete`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L386-L415) sends one `Acknowledge` or `ModifyAckDeadline` call for each message inside the concurrency slot. No throughput benchmark exists.
- R3. The receiver now reads the dead-letter policy. A retry policy, message ordering, exactly-once delivery, a filter, and a push or export target still cause no warning.
- R4. With `MaxAutoLeaseRenewalDuration = TimeSpan.Zero`, a message that was in flight for 6.5 seconds logged "Stopped extending the ack deadline ... because it reached the 00:00:00 renewal cap". Do not start the renewal loop when the cap is zero.
- R5. `PublisherClient.PublishAsync` takes no token, so a canceled `Send` waits up to 60 seconds for the publish.
- R6. [`DefaultPolicyRetries.FromSettings`](src/NServiceBus.Transport.GooglePubSub/DefaultPolicyRetries.cs#L16-L18) reads a third undocumented core key, `Recoverability.Immediate.Retries`, for every endpoint that receives. If a core update renames it, every such endpoint fails at startup, although the value is needed only for a warning about dead-letter policies. Read it with a fallback, and ask core for a supported API.

## Nice to have

### N1. Build and formatting hygiene

- [`NServiceBus.Transport.GooglePubSub.TransportTests.csproj`](src/NServiceBus.Transport.GooglePubSub.TransportTests/NServiceBus.Transport.GooglePubSub.TransportTests.csproj) still contains two absolute `D:\Code\Particular\...` paths.
- The unit test project still references NUnit 5.0.0, and the other two reference 4.6.1.
- `dotnet format --verify-no-changes` now reports one file, `AcceptanceTests\AssemblyInfo.cs`, for a final newline. Pull request #56 fixed the other eight.
- Five files still start with a UTF-8 byte order mark, and the main project file still mixes tabs and trailing spaces on lines 15 to 16.
- `AGENTS.md` still refers to `docs/guidelines/` and `.agents/skills/`, which do not exist.

### N2. Comments exceed the repository's comment rule

`AGENTS.md` limits a comment to two lines and asks for no dashes that join clauses. [`PullMessages`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L154-L168) now has comments of eight and five lines, and `SubscriptionPump.cs` has six comment blocks longer than two lines. Seven other files have at least one. The rationale is already in the decision records, so pointer comments would do. The `TODO` at [`MessageProcessor.cs` line 23](src/NServiceBus.Transport.GooglePubSub/MessageProcessor.cs#L23) remains.

### N3. Small code improvements

All items from the first review remain:

- `PubSubResourceName` uses `$` where `\z` is meant.
- `GooglePubSubTransport.ResolveProjectIdAsync` throws `System.Exception`.
- `ToPubsubMessage` copies the body where it could wrap it.
- Lease renewal measures time with `DateTimeOffset.UtcNow`.
- The dispatcher accepts a `Dispatch` after `ShutdownAsync` and builds a client that is never shut down.
- The stream sets no `MaxOutstandingBytes`.
- A message whose body and fault headers exceed 10,000,000 bytes cannot be moved to the error queue.

### N4. Small items in the reconnect code

The critical error threshold is now the option `TimeToWaitBeforeTriggeringCircuitBreaker`. Two items remain:

- The remark on [`ServiceEndpoint`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportOptions.cs#L106-L109) says `EmulatorDetection` takes precedence when `PUBSUB_EMULATOR_HOST` is set. With the default of `ProductionOnly`, the variable is ignored.
- `IsUnrecoverable` lists three statuses. `Unauthenticated`, `InvalidArgument`, and `Unimplemented` do not recover by retrying either. The list affects only the log level.

### N5. Small items in the code merged since the second review

- During the grace period for a deleted event subscription, each attempt logs at `Error` that the connection "failed with a status that will not recover on its own". The pump is waiting for the subscription to return, and a routine `Unsubscribe` on another instance produces about eight of these entries on every other instance. Log them at `Warning`, and say that the pump stops after the grace period.
- `TimeToWaitBeforeTriggeringCircuitBreaker` is both the time before a critical error and the grace period for a deleted event subscription. The decision record states this. A user who raises it to cover an infrastructure change also delays the report of an outage.

## Release readiness

Checked and in order:

- Public API. The approval file matches the code. The option names and defaults are consistent with the documentation.
- Documentation. `docs/topology.md`, `docs/configuration.md`, and `docs/message-headers.md` match the code that merged since the second review, apart from the `ServiceEndpoint` remark in N4.
- Dependencies. `dotnet list package --outdated` and `--vulnerable --include-transitive` report nothing for the transport project. A Release build writes dependency ranges, and the build has no warnings with the trim and AOT analyzers on.
- CI. The three test projects run in parallel against Pub/Sub on Windows and Linux.

Open before release:

- The three blockers in the release decision.
- `Package-README.md` does not mention any limitation of the transport.
- The release workflow still pushes to Octopus, and draft pull request #23, which replaces it, has been open since October. Decide which one releases 1.0.
- `Custom.Build.props` sets `MinVerMinimumMajorMinor` to `0.0`. Raise it after the 1.0 tag.
- Follow-ups that pull requests and decision records name and that this repository cannot show as done: the configuration and authentication guidance on docs.particular.net, the overflow header format for consumers that do not use NServiceBus, and the throughput benchmark.

## Open pull requests

Two pull requests are open besides this review.

| Pull request | State | Relation to this review |
|---|---|---|
| #65 [DO NOT MERGE] Add second pre-release code review findings | Draft | Replaced by this review. Its two comments are answered: the card for E9 became #66, and this is the pass requested after #75. |
| #23 Migrate release process to GitHub actions (main) | Draft, generated | Unchanged. See release readiness. |

## Areas reviewed with no findings

- The handling of unreadable messages, including the renamed attribute, the failed move, and a redelivery after a failed acknowledgment.
- The dead-letter policy: the last-delivery check, the move to the error queue for both the pipeline and satellites, and the two warnings.
- Stream health, the silence timeout, and the grace period for a deleted event subscription. Stopping a pump from its own pull loop does not deadlock.
- The topology rules for interface and abstract event types, declared event types, and startup validation of topic IDs.
- The dispatcher resolves every publish topic before it sends anything, so a rejected publish does not resend the rest of a batch on each retry.
- Acknowledgment order, completion against lease renewal, stop and shutdown, and the administration client cache, as in the earlier reviews.
- Secrets. The repository contains none, and CI authenticates with workload identity federation.

## Records consulted and limits of this review

Read:

- `AGENTS.md`, `docs/README.md`, the changes to every page under `docs/` since `12df898`, and in full the decision records for unsubscribing with several instances and for `TimeToBeReceived`.
- The descriptions of the pull requests merged since `12df898`: #55, #56, #63, #66, #67, #69, #72, and #75. The dependency updates were noted by title.
- The two comments on #65.
- Every file under `src/NServiceBus.Transport.GooglePubSub`. `PubSubClientFactory.cs` has not changed since the second review, where it was read in full, and was not read again.
- The unit tests by name, with the helpers of `SubscriptionPumpTests` and `MessageProcessorTests`. The test code added since the second review was not read line by line.
- Google's `SubscriberClientImpl` at tag 3.40.0 for its retry timings, as in the second review.

Run:

- The unit tests on a Release build, and `dotnet format --verify-no-changes`.
- The acceptance and transport tests against Pub/Sub, with the prefix `cr3-`.
- Temporary unit tests for C4, R7, and R4, and a temporary console program for the measurements. All were removed.

Limits:

- The measurements ran from one workstation, twice for flow control and once for the clock offset. They were not repeated with several subscribers or from another region.
- E3 was measured with the Pub/Sub API directly, not through an endpoint.
- R9 and the production trigger for R7 were not reproduced.
- The gcloud CLI on this workstation needs a new sign-in, so `scripts/Remove-PubSubResources.ps1` could not run. The 449 subscriptions and 450 topics with the prefix `cr3-` were removed through the Pub/Sub API with Application Default Credentials instead, and a second listing found none.
- No private context was available. `PARTICULAR_CONTEXT_ROOT` is not set in this environment.
