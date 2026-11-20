# Code review: NServiceBus.Transport.GooglePubSub

Reviewed on 2026-11-20 at commit `e1c860f` on `main`. The five open pull requests were checked the same day; see [Open pull requests](#open-pull-requests).

The transport is not ready to release. Four defects break or stall sending and receiving in ordinary use, and each is small to fix. The team has a draft proposal for one of them, C4, in pull request #55. No open pull request addresses the other three. The design, the documentation, and most of the receive-side concurrency handling are sound, and the review found no path that acknowledges a message before it is processed.

The four defects were reproduced with temporary unit tests against the current code. The tests were removed afterwards, and no file under `src/` was changed.

## How to read this document

Priority:

- Critical: breaks or stalls sending or receiving in normal use. Fix before any release, including a preview.
- Essential: affects reliability, operability, or public API that cannot change after 1.0. Fix or decide before 1.0.
- Recommended: improves performance or operability. Plan for 1.0 or shortly after.
- Nice to have: hygiene and small improvements.

Size:

- S: up to one day.
- M: two to five days.
- L: more than a week, or needs a design decision first.

Each finding states its evidence. "Reproduced" means a test showed the behavior. "By code reading" means the behavior follows from the code but was not run. "Inference" means the behavior depends on Pub/Sub service behavior that this review could not test, because the environment had no Google Cloud project.

## Summary

| ID | Finding | Priority | Size | Open pull request |
|---|---|---|---|---|
| C1 | Setting one publish batching option disables the flush timer, and sends hang | Critical | S | None |
| C2 | A failed publisher build is cached for its destination until restart | Critical | S | #58 edits the same code and does not fix it |
| C3 | Reconnect backoff never resets after a healthy stream | Critical | S | None |
| C4 | A message that cannot be mapped is redelivered in a tight loop | Critical | S to M | #55 proposes the fix, as a draft ADR |
| E1 | Persistent receive failures never raise a critical error | Essential | M | None |
| E2 | Stopping a pump can throw and skip the drain when the stream fails during shutdown | Essential | S | None |
| E3 | Delayed retries probably hold flow-control slots for the whole delay | Essential | S to verify, M to L to fix | #56 has an open measurement on the same mechanism |
| E4 | Each destination opens one gRPC channel per CPU core | Essential | S | None |
| E5 | Sending to a queue topic without its subscription loses the message without an error | Essential | M | None |
| E6 | Public API names and defaults that cannot change after 1.0 | Essential | S each, after a decision | None |
| E7 | Delayed sends and saga timeouts fail at run time, not at startup | Essential | S to L | None |
| E8 | Tests do not cover the paths where the critical defects are | Essential | M | #58 adds four dispatcher tests |
| R1 | A dead StreamingPull stream is not detected for up to 30 minutes | Recommended | M | None |
| R2 | Each acknowledgment is one unary RPC inside the concurrency slot | Recommended | M | #56 would remove the nack for immediate retries |
| R3 | The receiver does not warn about incompatible subscription settings | Recommended | S | #56 covers the dead-letter policy |
| R4 | `MaxAutoLeaseRenewalDuration = TimeSpan.Zero` logs a warning for each in-flight message | Recommended | S | None |
| R5 | `Dispatch` ignores cancellation once the publisher exists | Recommended | S | None |
| R6 | The transport depends on undocumented NServiceBus internals across minor versions | Recommended | S to M | #57 passes the contract tests on 10.2.10 |
| N1 | Build and formatting hygiene | Nice to have | S | None |
| N2 | Code comments exceed the repository's own comment rule | Nice to have | S | #56 would resolve the `TODO` |
| N3 | Small code improvements | Nice to have | S | None |

## Open pull requests

Five pull requests were open on 2026-11-20. Two are draft ADRs that overlap findings in this review. One changes the dispatcher next to a critical finding and adds a risk of its own. Two do not overlap any finding.

| Pull request | State | Relation to this review |
|---|---|---|
| #58 Create missing topic before publishing | Ready for review. The Windows and Linux checks had not finished when checked. | Edits the dispatcher beside C2 and leaves C2 in place. Three review points below. |
| #57 Update NServiceBus Core to 10.2.10 | Ready for review. Checks passed. | No overlap. Supports R6. |
| #56 Propose honoring a dead-letter topic configured on a subscription | Draft, ADR only. Checks passed. | Covers part of R3, resolves the `TODO` in N2, and shares a measurement with E3. |
| #55 Propose moving messages the receiver cannot read to the error queue | Draft, ADR only. Checks passed. | Proposes the fix for C4. |
| #23 Migrate release process to GitHub actions (main) | Draft, generated by automation. Checks passed. | No overlap. |

### Pull request #58: create missing topic before publishing

With installers enabled, the dispatcher creates an event topic before the first publish to it. Sends to queues are unchanged, and the ADR gives the same reason this review gives in E5: a queue topic without its subscription loses messages.

- C2 remains. The new `provisionedEventTopics` cache removes a failed entry, and the `publishers` cache beside it still does not. Fix C2 in this pull request or directly after it, because both changes touch `GetOrCreatePublisher` and its callers.
- A failed creation is retried on every publish, without a delay. `PubSubInstaller.CreateTopicIfMissing` always calls `CreateTopic` and relies on `AlreadyExists`. When the identity lacks `pubsub.topics.create`, every publish to a topic that already exists probably fails with `PERMISSION_DENIED`, and each one makes an administration call. Before this change that publish succeeded. The likely case is a send-only endpoint with installers enabled: it creates no queues, so it needed no create permission until now. At a high publish rate the repeated calls also use up the project's administration quota, which other endpoints share. This is by code reading. The permission order is inference from `docs/topology.md`, which states that Pub/Sub checks the create permission before existence for subscriptions. Options: read the topic first, as `GetOrCreateSubscription` does, or keep a failure for a short time before the next attempt.
- The shared creation task captures the first caller's `CancellationToken`. When that caller is canceled, concurrent publishes of the same event type fail with `OperationCanceledException`. `PubSubClientFactory.GetOrBuildAdmin` shows the pattern to follow: build without the caller's token, and let each caller cancel its own wait.
- The four new unit tests call the internal `EnsureEventTopicExists` directly. None goes through `Dispatch`, so nothing checks that creation is skipped when installers are disabled or when `ThrowOnMissingTopicWhenPublishing` is set. The tests inject the fake client by setting a private field of `PubSubClientFactory` through reflection, which adds to the reflection noted in E8. A `CallInvoker` registered in the service provider reaches both the administration call and the publish call through `Dispatch`, without reflection.
- The transport test against Google Cloud covers the main path: publish, confirm that the topic exists, subscribe, publish, receive.
- The description has a heading that repeats the title, and its link to the ADR is relative, so it does not resolve from the pull request. It lacks the `Guidelines:` line and the list of `docs/` pages reviewed that `AGENTS.md` asks for. The ADR joins clauses with dashes in several places.

### Pull request #55: move messages the receiver cannot read to the error queue

This draft describes C4: the same cause, the same inputs, and the same contract reference. It was opened on 2026-11-18 and contains no code, so C4 stays Critical until the implementation exists.

Its design improves on the fix that this review first suggested for C4. ServiceControl reads the error queue through this transport's receiver, so an unchanged copy would fail there in the same way. The ADR renames the overflow attribute on the copy, removes the `TimeToBeReceived` attribute, and adds fault headers.

Points for the review of the ADR:

- Catch every exception from `FromPubsubMessage`, not only the three inputs the ADR lists. By code reading, a JSON object with a value that is not a string throws `JsonException`, and JSON `null` throws `NullReferenceException`.
- When the move fails, the ADR sets a 10-second ack deadline and logs an error. For a message that core can process, a failed move to the error queue raises a critical error, because `OnError` throws. Consider the same here. A missing error queue affects the whole endpoint, and the ADR accepts that such a message retries until retention expires.
- If E3 is confirmed, each message that waits those 10 seconds holds a flow-control slot.

### Pull request #56: honor a dead-letter topic configured on a subscription

This draft changes the receive design: immediate retries run in memory, and the receiver reads `DeadLetterPolicy` at startup.

- R3. The startup warning for a low `MaxDeliveryAttempts` covers the dead-letter policy. The other settings listed in R3 remain: retry policy, ordering, exactly-once delivery, filters, and push or export targets.
- N2 and R6. In-memory immediate retries make the immediate failure count exact, which resolves the `TODO` in `MessageProcessor`. The delayed retry count is still kept for each instance. The ADR lists that as an open question.
- E3. The ADR marks one behavior as not yet measured: whether a delayed retry counts as exactly one delivery attempt. E3 needs a measurement of the same mechanism, a message whose ack deadline was extended and then expires. Measure both in one experiment against Google Cloud.
- R2. Each immediate retry today costs one `ModifyAckDeadline` call and one redelivery. In-memory retries remove both.

Points for the review of the ADR:

- Pump restarts use delivery attempts. `ChangeConcurrency` stops every pump, and each message that waits for a slot is nacked. Core calls `ChangeConcurrency` when consecutive failures start rate limiting and again when rate limiting ends. The ADR's budget allows one spare attempt. With `MaxDeliveryAttempts` of 5, a few rate-limiting cycles can forward waiting messages that no handler ever saw. Either include these restarts in the budget, or keep waiting messages across a concurrency change.
- The ADR does not say what happens to the remaining in-memory retries when `StopReceive` is called. Without a rule, a stop waits for up to six handler runs for each in-flight message. State that the receiver nacks the message instead of starting another attempt.
- With a dead-letter policy, the ADR nacks an unreadable message until Pub/Sub forwards it. That is up to 100 immediate redeliveries, and the fallback depends on `delivery_attempt` being 0 when IAM roles are missing, which the ADR itself marks as unverified. Moving the message to the error queue in every case, as #55 proposes, takes one delivery, needs no assumption about IAM, and keeps the message visible in ServicePulse.
- "Calls `OnMessage` again with the original headers" needs a precise meaning. For a message in a delayed retry, the headers of the delivery are the stored snapshot, not the attributes. Core's contract also requires a separate copy for each call.
- The startup warning needs the number of delayed retries in core's default policy. That is the same undocumented settings key as in R6.

### Pull request #57: update NServiceBus Core to 10.2.10

A version change in three project files. The checks passed, including `CoreDelayedRetryContractTests`, which guards the dependency in R6. No concerns. The changed line in the main project file keeps the tab and trailing spaces noted in N1.

### Pull request #23: migrate release process to GitHub actions

Generated from the organization's template. It replaces `release.yml` with four workflows that call `Particular/deployment-workflows` at tag `1.0.0`. Nothing in it is specific to this transport, and this review did not read the shared workflows it calls.

One question before it leaves draft: the `build-artifacts` job attaches packages to a draft release, and the calling workflow grants `contents: write` only to the staging job. Confirm that the repository's default token permissions, or the shared action, cover that step.

## Critical

### C1. Setting one publish batching option disables the flush timer, and sends hang

Size: S. Evidence: reproduced.

[`PubSubClientFactory.BuildBatchingSettings`](src/NServiceBus.Transport.GooglePubSub/PubSubClientFactory.cs#L218-L221) creates `new BatchingSettings(count, bytes, delay)` when any of the three options is set, and passes `null` for the others. `PublisherClient` does not treat those nulls as its defaults:

- A null `DelayThreshold` means no timer. The batch is sent only when it reaches a size threshold or the client shuts down. See [`PublisherClientImpl.DelaySendBatch`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/PublisherClientImpl.cs#L375-L378).
- A null count or byte threshold becomes the API maximum, 1,000 messages or 10,000,000 bytes, not the default of 100 messages or 1 MB. See [the constructor](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/PublisherClientImpl.cs#L145-L148).

Results from a test that published one message through a client built by the factory:

| Options set | Publish completed within 3 seconds | Publish RPCs sent |
|---|---|---|
| None | Yes | 1 |
| `MaxOutstandingMessages = 50` only | No | 0, until shutdown |
| `MaxOutstandingBytes = 500000` only | No | 0, until shutdown |
| `PublishDelay = 25 ms` only | Yes | 1 |

With only a count or byte option set, `Dispatch` does not return until 49 more messages go to the same topic. A handler that sends one message hangs, its incoming message is renewed for up to 60 minutes, and `IMessageSession.Send` never completes.

[`docs/configuration.md`](docs/configuration.md#settings), the XML documentation on [`GooglePubSubTransportOptions`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportOptions.cs#L41-L58), and pull request #15 all state that an unset value uses the SDK default.

Suggested fix:

1. Start from `PublisherClient.DefaultBatchingSettings` and replace only the values that are set.
2. Validate the ranges in the option setters: 1 to 1,000 messages, 1 to 10,000,000 bytes, and a positive delay. Today an invalid value fails in `PublisherClient.Settings.Validate` on the first send to each destination, and C2 then caches that failure.
3. Add a test for each combination. A `CallInvoker` registered in the service provider works as the seam.

### C2. A failed publisher build is cached for its destination until restart

Size: S. Evidence: reproduced for a failed build. The canceled-token variant is by code reading.

[`GooglePubSubMessageDispatcher.GetOrCreatePublisher`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageDispatcher.cs#L112-L113) stores a `Lazy<Task<PublisherClient>>` for each destination and never removes a faulted or canceled entry.

In the test, the first build for a destination failed once. Three later sends to that destination failed with the same exception, and the build was never attempted again. A send to another destination succeeded.

A transient failure while the first publisher for a destination is built, such as a credential lookup or a metadata server timeout, therefore breaks every later send to that destination until the process restarts. When the destination is the error queue, every failed message then raises a critical error.

The shared build also captures the first caller's `CancellationToken`. If the build observes that token, one canceled request leaves a canceled task in the cache. The test configuration did not observe the token, so this variant was not reproduced.

The receiver and the administration clients already handle this case: [`StartPump`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageReceiver.cs#L163-L172) removes a faulted entry, and [`GetOrBuildAdmin`](src/NServiceBus.Transport.GooglePubSub/PubSubClientFactory.cs#L84-L107) replaces a faulted build and runs the shared build without the caller's token.

Suggested fix: remove the entry when the build faults or is canceled, build with `CancellationToken.None`, and let each caller cancel its own wait with `WaitAsync(cancellationToken)`.

Pull request #58 edits this file. It adds a second cache that removes a failed entry and leaves `publishers` as it is; see [Pull request #58](#pull-request-58-create-missing-topic-before-publishing).

### C3. Reconnect backoff never resets after a healthy stream

Size: S. Evidence: reproduced. How often Pub/Sub ends a stream with an error is inference.

In [`SubscriptionPump.PullMessages`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L94-L124), `backoff` returns to zero only when `RunStream` returns without an exception. Every exception doubles it, up to 30 seconds, and logs a warning with the exception. A stream that delivered messages for half an hour and then ended with a status counts as a failure.

In the test, three streams each delivered and acknowledged a message and then ended with `UNAVAILABLE`. The pump waited 1.0, 2.0, and 4.0 seconds before the next reconnects.

A stream ends with an exception at least every 30 minutes:

- GAX gives `StreamingPull` a default deadline of 1,800 seconds. See [`StreamingPullSettings`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberServiceApiClient.g.cs#L241-L242). The pump passes only a cancellation token in [`RunStream`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L129), so the default applies and the call ends with `DEADLINE_EXCEEDED`.
- Google's `SubscriberClient` expects the server to end streams with `UNAVAILABLE`. It treats that status after a healthy period as success, and it resets its retry state on every response it receives. See [`RecordFailureAndCheckForRetry`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L1353-L1360) and [`HandlePullMessageData`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/SubscriberClientImpl.SingleChannel.cs#L453-L456).

From the sixth stream end on, each subscription stops pulling for 30 seconds every time its stream is recycled, and logs a warning that reads like an outage. No message is lost.

The [StreamingPull decision record](docs/decisions/2026-10-20-streaming-pull.md) and `SubscriptionPumpTests.StreamEnding_ReconnectsImmediately` assume that the periodic close is a clean end of the response stream. This review could not confirm what the service sends. Google's documentation says only that the servers close the connection after a time period.

Suggested fix:

1. Reset the backoff when a stream has delivered a response or has stayed open longer than a threshold.
2. Log an expected stream end at `Debug` or `Information`. Keep `Warning` for a stream that fails before it becomes healthy.
3. Set the call's expiration explicitly instead of inheriting the default.
4. Add tests for a failed stream, the growing backoff, and the reset.
5. Correct the decision record after confirming against Pub/Sub how streams end.

### C4. A message that cannot be mapped is redelivered in a tight loop

Size: S to M. Evidence: reproduced.

[`MessageProcessor.Process`](src/NServiceBus.Transport.GooglePubSub/MessageProcessor.cs#L43) calls `PubSubMessageMapper.FromPubsubMessage` outside its `try` block. [`FromPubsubMessage`](src/NServiceBus.Transport.GooglePubSub/PubSubMessageMapper.cs#L107-L120) throws when the `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` attribute is not a number, exceeds the data length, or points at bytes that are not a JSON object. [`SubscriptionPump.ProcessMessage`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L203-L208) then logs an error and sets the ack deadline to zero.

In the test, a message with the attribute value `abc` was never passed to `onError` and never acknowledged. The pump set its ack deadline to zero.

Pub/Sub redelivers such a message at once. It loops until subscription retention expires, seven days for a subscription the transport created. Each attempt logs an error and takes a concurrency slot. Any publisher with rights on the topic can cause this, including a non-NServiceBus system that sets the attribute by mistake.

Core's [recoverability contract](https://github.com/Particular/NServiceBus/blob/master/docs/recoverability.md#messages-core-cannot-process) asks the transport to move a message it cannot turn into a `MessageContext` to the error queue or a native dead-letter queue.

Draft pull request #55 proposes the handling as an ADR and has no code yet. Follow its design instead of a plain copy to the error queue: ServiceControl reads the error queue through this transport's receiver, so the copy must not keep the attribute that failed. See [Pull request #55](#pull-request-55-move-messages-the-receiver-cannot-read-to-the-error-queue) for three points on the ADR.

When it is implemented, add tests for a non-numeric length, a length beyond the data, invalid JSON, a JSON object with a value that is not a string, and JSON `null`.

## Essential

### E1. Persistent receive failures never raise a critical error

Size: M. Evidence: by code reading.

[`PullMessages`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L109-L122) retries every failure indefinitely and logs a warning every 30 seconds. It treats `NOT_FOUND` for a deleted subscription, `PERMISSION_DENIED`, and `FAILED_PRECONDITION` for a push subscription the same as a network error. The endpoint stays up and receives nothing. The receiver has the `criticalErrorAction`, but only `MessageProcessor` uses it.

Google's `SubscriberClient` stops on a status that is not recoverable and after 100 consecutive failures. Other Particular transports raise a critical error after repeated failures over a period.

Suggested fix: add a circuit breaker that arms on the first stream failure, disarms when a stream becomes healthy, and raises a critical error after a configured time. Log statuses that cannot recover at `Error`.

### E2. Stopping a pump can throw and skip the drain when the stream fails during shutdown

Size: S. Evidence: by code reading. Not reproduced.

The two exception filters in [`PullMessages`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L105-L109) leave a gap. When the token is canceled and the exception is not a cancellation, for example `UNAVAILABLE` during an outage, neither filter matches and the pull loop faults.

[`Stop`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L70-L92) awaits the pull loop first. If it faults, `Stop` throws before it waits for in-flight handlers and before it stops lease renewal. `StopReceive` then throws, and [`Shutdown`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportInfrastructure.cs#L115-L125) skips the dispatcher and factory shutdown because it has no `try`/`finally`. This is most likely during a Pub/Sub outage, which is when endpoints are restarted.

Suggested fix: once cancellation is requested, treat any exception from the stream as the end of the loop. Make `Stop` and `Shutdown` continue their remaining steps in `finally` blocks.

### E3. Delayed retries probably hold flow-control slots for the whole delay

Size: S to verify, M to L to fix if confirmed. Evidence: inference.

The pump opens each stream with [`MaxOutstandingMessages = maxConcurrency`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L133-L139). The `StreamingPullRequest.max_outstanding_messages` field in `pubsub.proto` says the server stops sending when that many messages "have not yet been acked or nacked". A delayed retry sets the ack deadline to between 1 and 600 seconds and does neither. The message therefore probably counts as outstanding until its deadline expires. Google's documentation does not say, and the [delayed retries decision record](docs/decisions/2026-10-15-delayed-retries-ack-deadline.md) does not discuss flow control.

If this is right, with the default concurrency of `max(2, processor count)`, that many failing messages stop all delivery from the subscription for 10 seconds, then 20, then 30 under the default policy. When one message type fails because a dependency is down, healthy message types in the same queue wait behind it. Other transports move a delayed retry out of the queue.

To verify, run an endpoint with a concurrency of 2 against Pub/Sub. Send two messages that always fail into a 30-second delayed retry, then one that succeeds, and measure when the third is delivered. Draft pull request #56 lists a related measurement as not yet done: whether a delayed retry counts as one delivery attempt. Run both in the same experiment.

If confirmed, options include a flow-control window larger than the concurrency limit, which the shared `SemaphoreSlim` already makes safe, or publishing a copy for delayed retries. Record the measurement and the choice in the decision record.

### E4. Each destination opens one gRPC channel per CPU core

Size: S. Evidence: by reading the SDK source. Not measured.

The dispatcher keeps one `PublisherClient` for each destination and does not set `ClientCount`. [`PublisherClientBuilder`](https://github.com/googleapis/google-cloud-dotnet/blob/Google.Cloud.PubSub.V1-3.40.0/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/PublisherClientBuilder.cs#L110-L125) then creates `Environment.ProcessorCount` clients, each with its own channel, and `PublisherClientImpl` rotates batches across them.

An endpoint on a 16-core host that sends to 20 destinations can open up to 320 HTTP/2 connections, each with its own TLS handshake. This costs memory, first-send latency, and NAT ports.

Suggested fix: set `ClientCount` to 1 or another small number, or share a small set of `PublisherServiceApiClient` instances across destinations through the public `PublisherClientImpl` constructor. Measure before choosing.

### E5. Sending to a queue topic without its subscription loses the message without an error

Size: M. Needs a design decision. Evidence: documented behavior.

[`docs/topology.md`](docs/topology.md#queues) states that a send to a queue whose topic exists without its subscription succeeds and the message is lost. This is the only path found where a command disappears without an error on either side. It arises in three ways:

- [`CreateQueue`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportInfrastructure.cs#L109-L113) creates the topic and then the subscription. A crash or a missing `pubsub.subscriptions.create` permission between the two calls leaves the topic alone.
- Someone deletes the subscription, by hand or through infrastructure drift.
- Deployment provisions the topic and forgets the subscription.

A sender cannot detect any of these today. Consider checking, on the first send to each queue destination, that the subscription with the queue's ID exists, and throwing when it does not. The cost is one `GetSubscription` call for each destination in each process, and the `pubsub.subscriptions.get` permission for senders. If the check is rejected, record the reason in an ADR, because the question will return.

### E6. Public API names and defaults that cannot change after 1.0

Size: S each, after a decision. Evidence: by code reading.

- Namespace. The public types are in `Transport.GooglePubSub`, while the package and assembly are `NServiceBus.Transport.GooglePubSub`. Other Particular transports put the transport type in `NServiceBus`, so `using NServiceBus;` is enough. Inside any `NServiceBus.*` namespace, `Transport.GooglePubSub` resolves against `NServiceBus.Transport` first, which is why the test projects write `using global::Transport.GooglePubSub;`. The namespace dates from the first commit, and `docs/README.md` lists no decision for it.
- Batching option names. `MaxOutstandingMessages` and `MaxOutstandingBytes` set publish batch thresholds. In Pub/Sub, "max outstanding" names flow control, and the pump uses `MaxOutstandingMessages` on the stream with that meaning. Names such as `PublishBatchMaxMessages`, `PublishBatchMaxBytes`, and `PublishBatchDelay` say what the options do.
- Emulator default. `EmulatorDetection` defaults to `EmulatorOrProduction`, while Google's builders default to `None`. A stray `PUBSUB_EMULATOR_HOST` in production sends all traffic to an unauthenticated plaintext endpoint, and the transport logs nothing. Default to `ProductionOnly`, or log a warning at startup when the emulator is selected.
- `GooglePubSubTransportOptions.EmulatorDetection` exposes a `Google.Api.Gax` type in the public API. Decide whether that coupling is intended.

### E7. Delayed sends and saga timeouts fail at run time, not at startup

Size: S for a startup check and documentation, L for the feature. Evidence: by code reading. The limit itself is recorded in the delayed retries decision record.

The transport reports `SupportsDelayedDelivery`, so core does not reject delayed delivery at startup. [`ThrowIfDelayedDeliveryRequestedBehavior`](src/NServiceBus.Transport.GooglePubSub/ThrowIfDelayedDeliveryRequestedBehavior.cs) throws `NotSupportedException` when a handler requests a delay. An endpoint with a saga timeout starts normally and fails the first time a saga requests one. That message then goes through every retry to the error queue.

This is a product decision, not a defect. Before 1.0:

- Check whether core's saga metadata allows a startup failure for an endpoint that has saga timeouts.
- State the limit at the top of the package documentation. `Package-README.md` does not mention it.

### E8. Tests do not cover the paths where the critical defects are

Size: M. Evidence: by reading the tests.

The unit tests that exist are careful. All 202 pass in six seconds on a Release build. The receiver's subscribe, unsubscribe, stop, and concurrency races are covered well, and so are the header mapping limits. The gaps are these:

- Dispatcher publish path. `DispatcherTests` covers the rejection of delayed delivery and the capture of satellite retries. No unit test sends or publishes a message. Nothing covers the destination prefix in the dispatcher, publisher caching, the skip for a missing event topic, or shutdown. No test references `ThrowOnMissingTopicWhenPublishing` except the binding tests. Pull request #58 adds four tests for topic creation. They call an internal method directly, so these gaps remain after it merges.
- Batching behavior. The tests check that the three options bind. None checks what a `PublisherClient` built from them does.
- Stream failure. The only reconnect test ends the stream cleanly. No test covers a failed stream, the backoff, a stop during a failure, a lease that reaches the cap, a failed renewal, or a failed nack.
- Time. `SubscriptionPump` reads the system clock and a real five-second timer. `Stop_NacksMessageWaitingForSlotOnlyAfterRenewalInProgressCompletes` waits up to 15 seconds for a tick, and two tests read the private fields `leases` and `pullCancellation` through reflection. An injected `TimeProvider` would remove both.
- Malformed input. No test passes a malformed overflow attribute to `FromPubsubMessage`.
- Acceptance tests. The project removes `Routing\When_publishing.cs` and `Outbox\When_publishing_with_outbox.cs` because of a 10-second `CancelAfter`. That drops core's main native publish tests. Replace them with local copies that use a longer timeout, as the transport tests already do for two files.
- Missing scenarios against Pub/Sub: two instances of one endpoint, which the delayed retry state depends on; a message near 10 MB; an endpoint that runs longer than 30 minutes, which would have shown C3; and a throughput benchmark, which the StreamingPull decision record lists as follow-up.

`When_stopping_with_message_waiting_for_concurrency_slot` waits two seconds and, by its own comment, passes without covering the nack when the event arrives late. Consider a signal instead of the delay.

## Recommended

### R1. A dead StreamingPull stream is not detected for up to 30 minutes

Size: M. Evidence: by reading the GAX source. Not reproduced.

GAX's `GrpcNetClientAdapter` ignores the `KeepAliveTime` channel option, so the channel sends no HTTP/2 keep-alive pings. The pump also does not use Pub/Sub's stream keep-alive, which Google's `SubscriberClient` uses: a ping every 30 seconds and a pong expected within 15. A connection that a NAT gateway or firewall drops without a reset leaves the pump waiting until the 1,800-second call deadline. Nothing is logged in that time.

Suggested fix: set `SocketsHttpHandler.KeepAlivePingDelay` and `KeepAlivePingTimeout` through the adapter options. [`EnsureGrpcChannelLogging`](src/NServiceBus.Transport.GooglePubSub/PubSubClientFactory.cs#L202-L211) already customizes the adapter, but only when a service provider exists.

### R2. Each acknowledgment is one unary RPC inside the concurrency slot

Size: M. Evidence: by code reading. Not measured.

[`Complete`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L224-L253) sends one `Acknowledge` or `ModifyAckDeadline` request for each message, and the slot is released only after the call returns. Throughput for each slot is limited by handler time plus one round trip, and the number of RPCs equals the number of messages. Google's client batches both.

Run the throughput benchmark first. If acknowledgment dominates, batch ack IDs over a short window and keep recording failed acknowledgments.

### R3. The receiver does not warn about incompatible subscription settings

Size: S. Evidence: by code reading.

[`BuildAndStartPump`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageReceiver.cs#L175-L191) reads each `Subscription` and uses only its retention. The same object shows settings that change the transport's behavior:

- A dead-letter policy, which `docs/topology.md` says not to add, because retries use up delivery attempts.
- A retry policy, whose backoff lengthens immediate and delayed retries.
- Message ordering and exactly-once delivery.
- A filter, a push endpoint, or a BigQuery or Cloud Storage target.

Log a warning for each at startup, or fail for the ones that cannot work.

Draft pull request #56 proposes this for the dead-letter policy and changes the guidance from "do not add one" to a supported configuration. The other settings are not covered by any open pull request.

### R4. `MaxAutoLeaseRenewalDuration = TimeSpan.Zero` logs a warning for each in-flight message

Size: S. Evidence: by code reading.

Zero is documented as "disables lease renewal". In [`DueAckIds`](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L285-L294) every lease is then at the cap, so each message in flight at a five-second tick logs "Stopped extending the ack deadline ... because it reached the 00:00:00 renewal cap". Do not start the renewal loop when the cap is zero.

The comment at [lines 20 to 21](src/NServiceBus.Transport.GooglePubSub/SubscriptionPump.cs#L20-L21) refers to a 10-second subscription deadline. The stream sets its own 60-second deadline, which applies instead.

### R5. `Dispatch` ignores cancellation once the publisher exists

Size: S. Evidence: by code reading.

`PublisherClient.PublishAsync` takes no token, and the publish call retries for up to 60 seconds. A canceled `Send` and a forced stop both wait for it. Consider `WaitAsync(cancellationToken)` and document that the publish can still complete.

### R6. The transport depends on undocumented NServiceBus internals across minor versions

Size: S to M. Evidence: by code reading. The decision record states the dependency.

[`AckDeadlineDelayedRetryFeature`](src/NServiceBus.Transport.GooglePubSub/AckDeadlineDelayedRetryFeature.cs#L13-L15) reads two core settings keys, and `AckDeadlineDelayedRetry` depends on side effects of `DelayedRetry.GetRoutingContexts`. The contract tests catch a change when the transport is built. A user who updates NServiceBus within the allowed version range gets a startup failure instead. Before 1.0, ask core for a supported API, or limit the upper bound to the tested minor version.

Pull request #57 updates core to 10.2.10, and the contract tests pass on it.

The delayed retry count is kept for each endpoint instance, which the decision record accepts. Add a test with two instances, and state the effect in the user documentation. Draft pull request #56 would make the immediate failure count exact by running immediate retries in memory. It leaves the delayed retry count as an open question.

## Nice to have

### N1. Build and formatting hygiene

- [`NServiceBus.Transport.GooglePubSub.TransportTests.csproj`](src/NServiceBus.Transport.GooglePubSub.TransportTests/NServiceBus.Transport.GooglePubSub.TransportTests.csproj#L33-L39) contains two absolute `D:\Code\Particular\...` paths. They do nothing on any other machine.
- The unit test project references NUnit 5.0.0. The other two test projects reference 4.6.1.
- `dotnet format --verify-no-changes` reports a final newline in nine repository files, against `insert_final_newline = false`: `PubSubEventTopology.cs`, `PubSubInstaller.cs`, `PubSubResourceName.cs`, `ResourceNamePrefixer.cs`, `GooglePubSubTransportInfrastructureTests.cs`, `PubSubEventTopologyTests.cs`, `ResourceNamePrefixerTests.cs`, `TransportTestsConfiguration.cs`, and `When_sending_headers_exceeding_attribute_limits.cs`. It reports nothing else in the repository's own code.
- Five files start with a UTF-8 byte order mark and the rest do not.
- The main project file mixes tabs and trailing spaces on [lines 15 to 16](src/NServiceBus.Transport.GooglePubSub/NServiceBus.Transport.GooglePubSub.csproj#L15-L16), and `MessageProcessor.cs` has a doubled blank line at lines 20 to 21.
- `AGENTS.md` refers to `docs/guidelines/`, `docs/guidelines/README.md`, `.agents/skills/`, and `.claude/skills/`. None of them exists, and `docs/README.md` lists no guidelines.

### N2. Code comments exceed the repository's own comment rule

`AGENTS.md` limits a comment to one line, two at most, and asks for no dashes that join clauses. These comments are longer and carry rationale that belongs in `docs/topology.md` or a decision record:

- [`GooglePubSubSubscriptionManager.cs` lines 141 to 148](src/NServiceBus.Transport.GooglePubSub/GooglePubSubSubscriptionManager.cs#L141-L148)
- [`GooglePubSubMessageReceiver.cs` lines 22 to 28](src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageReceiver.cs#L22-L28)
- [`PubSubEventTopology.cs` lines 27 to 35 and 46 to 49](src/NServiceBus.Transport.GooglePubSub/PubSubEventTopology.cs#L27-L49)
- [`AckDeadlineDelayedRetry.cs` lines 59 to 61](src/NServiceBus.Transport.GooglePubSub/AckDeadlineDelayedRetry.cs#L59-L61)
- [`GooglePubSubTransportInfrastructure.cs` lines 117 to 121](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransportInfrastructure.cs#L117-L121)

The `TODO` at [`MessageProcessor.cs` line 23](src/NServiceBus.Transport.GooglePubSub/MessageProcessor.cs#L23) repeats a limit that the delayed retries decision record already states. Replace it with a pointer comment. Draft pull request #56 would remove the limit it describes.

### N3. Small code improvements

- [`PubSubResourceName`](src/NServiceBus.Transport.GooglePubSub/PubSubResourceName.cs#L14): `$` also matches before a final newline. Use `\z`.
- [`GooglePubSubTransport.ResolveProjectIdAsync`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubTransport.cs#L96) throws `System.Exception`. Use `InvalidOperationException`.
- [`PubSubMessageMapper.ToPubsubMessage`](src/NServiceBus.Transport.GooglePubSub/PubSubMessageMapper.cs#L74) copies the body. `Dispatch` awaits the publish, so `UnsafeByteOperations.UnsafeWrap(message.Body)` is safe and saves one allocation the size of the body for each message. The overflow path already wraps.
- `SubscriptionPump` measures leases with `DateTimeOffset.UtcNow`. A clock adjustment can skip renewals or reach the cap early. Use `TimeProvider.GetTimestamp`.
- [`GooglePubSubMessageDispatcher.ShutdownAsync`](src/NServiceBus.Transport.GooglePubSub/GooglePubSubMessageDispatcher.cs#L31-L39) clears the cache, so a later `Dispatch` builds a client that is never shut down. Reject dispatches after shutdown.
- The stream sets no `MaxOutstandingBytes`. Memory use is bounded by concurrency, multiplied by the number of subscriptions and by up to 10 MB.
- A message whose body and fault headers together exceed 10,000,000 bytes cannot be moved to the error queue. `onError` throws, and the message loops with a critical error on each attempt. `docs/message-headers.md` notes that the dispatcher does not check the limit.

## Areas reviewed with no findings

- Acknowledgment order. A message is acknowledged only after the pipeline and `Dispatch` complete. The claims in `docs/publish-batching-reliability.md` match the SDK source.
- Completion against renewal. `Complete` removes the lease and waits for the running renewal before it sets a deadline. A test covers it.
- The receiver contract for stopping, cancellation, `ChangeConcurrency`, and subscriptions added or removed while running. The code follows core's [message receiver contract](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md), and the unit and transport tests cover the races.
- Recoverability. `OnError` is called once for each failure, not on shutdown cancellation, and a throwing `OnError` raises the critical error the contract names.
- Administration client caching, including failed builds, canceled callers, and shutdown.
- Header mapping at the attribute limits, in both directions.
- Code style. `ConfigureAwait(false)`, cancellation filters, source-generated logging, nullable annotations, and the trim and AOT analyzers are used consistently. The public API has an approval test.
- Secrets. The repository contains none, and CI authenticates with workload identity federation.

## Security notes

The transport handles no credentials itself. The trust boundary is publish permission on a topic. The findings with a security aspect are C4, where any publisher can stall an endpoint, and the emulator default in E6. The permissions the transport needs are documented in `docs/topology.md`, including `pubsub.subscriptions.list` on the project and `pubsub.topics.create` for installers even when the topic exists.

## Feedback on the gcp-pubsub skill

The skill at `skills.sh/dawiddutoit/custom-claude/gcp-pubsub` was read as reference material: its `SKILL.md` and `references/detailed-guide.md`, not its examples or scripts. It did not contribute to any finding above. Those came from the Google .NET client source, `pubsub.proto`, and the NServiceBus transport contracts.

What works:

- The step structure is clear, and it covers the right topics for an introduction: Application Default Credentials, acknowledge after success, a dead-letter topic with a retry policy, flow control, the emulator, and the three IAM roles.

What does not work:

- It covers Python only. Nothing maps to the .NET `PublisherClient` or `SubscriberServiceApiClient`.
- It is thin where a transport needs depth. It says nothing about lease extension, StreamingPull reconnects, publisher batching settings, ordering, exactly-once delivery, retention, or subscription expiration.
- The dead-letter sample in the detailed guide acknowledges the message on the last attempt and prints "moving to DLQ". An acknowledgment deletes the message, so the sample loses it.
- The idempotency pattern keeps message IDs in an in-memory set, which is lost on restart and not shared between instances.
- It recommends a service account key file for production. Google recommends attached service accounts or workload identity.
- The dead-letter setup does not grant the Pub/Sub service agent the publisher and subscriber roles that forwarding needs.

Suggestions:

- Fix the dead-letter sample and the key-file advice first, because both cause harm if copied.
- Add a reference page on subscriber lease management and flow control, with the limits: 10 to 600 seconds for an ack deadline, 100 attributes, 1,024 bytes for an attribute value, and 10 MB for a request.
- Add a language-neutral review checklist, so the skill is useful outside Python.
- Note where the emulator differs from the service. It does not enforce attribute limits, and it delivers empty attribute values that the service drops. This repository documents both.

## Records consulted and limits of this review

Read:

- `docs/README.md`, `docs/topology.md`, `docs/configuration.md`, `docs/message-headers.md`, and `docs/publish-batching-reliability.md`.
- The StreamingPull and delayed retries decision records.
- Core's contracts on `master`: message receivers, message dispatchers, recoverability, and infrastructure setup.
- Merged pull requests #15 and #24.
- The description and full diff of each open pull request: #23, #55, #56, #57, and #58. Their branches were not checked out or run.
- `Google.Cloud.PubSub.V1` source at tag 3.40.0, the GAX `ClientBuilderBase` and `GrpcNetClientAdapter` on `main`, and `pubsub.proto` on `master`. The GAX files were not read at the exact referenced version.
- Every file in the transport project, the unit tests for the pump, processor, and dispatcher, and the configuration of the transport and acceptance test projects. The other unit test files were surveyed by test name.

Run:

- The unit test project on a Release build: 202 passed.
- `dotnet format --verify-no-changes` on the solution.
- Temporary tests for C1 to C4, since removed.

Not done:

- The transport tests and acceptance tests were not run. They create resources in a Google Cloud project.
- Nothing was tested against Pub/Sub or the emulator. E3, R1, and the frequency in C3 rest on that.
- The other five decision records and pull requests #22 and #41 were not read in detail.
- No private context was available. `PARTICULAR_CONTEXT_ROOT` is not set in this environment.
- The working tree had an uncommitted edit to `docs/decisions/2026-10-31-header-overflow.md`. This review did not cover it and did not change it.
