# Delayed Retries Spike

Explores two kinds of delay for the NServiceBus Google Cloud Pub/Sub transport:

- **Delayed retries:** short delays, at most 24 hours in total per message.
- **Delayed messages:** delayed sends and saga timeouts, which must support delays of at least 1 year
  (see [Long delays](#long-delays-saga-timeouts-requirement-at-least-1-year)).

All results below come from runs against a real Google Cloud project on 2026-10-08, unless stated otherwise.
How to run the tests is described in an [appendix](#appendix-running-the-tests).

## Strategy matrix

### A — `ModifyAckDeadline` (no copy, same message identity)

Delay a retry by extending the ack deadline to `delay` seconds and letting it expire.
No copy of the message is published; the original `MessageId` is preserved.

**Hard limit:** 600 s (Pub/Sub API maximum, confirmed; see [Pub/Sub behavior verified](#appendix-pubsub-behavior-verified)).

**NServiceBus integration ("no copy" pattern):**
The transport registers a Feature via `TransportDefinition.EnableEndpointFeature<T>()`.
A pipeline behavior intercepts `DelayedRetry`, stashes the delay in `TransportTransaction`,
and returns an empty routing context list (no copy dispatched).
The pump reads the delay from `TransportTransaction` after `onError` returns and calls
`ModifyAckDeadline`. Precedent: `NonDurableTransport` + `InlineExecutionRecoverabilityBehavior`,
`FaultsDeadLetteringFeature` (ASB).

**Retry notification and metric:** `OnMessageBeingRetried` and the delayed-retry metric only fire for
actions that are a `DelayedRetry`. Deriving the no-copy action from `DelayedRetry` and discarding the copy
keeps both, but relies on undocumented core behavior. Not spiked. Details in an
[appendix](#appendix-retry-notification-and-metric-in-nservicebus-core).

**Headers:** `NServiceBus.Retries` and `NServiceBus.Retries.Timestamp` can't be written back to the
Pub/Sub message, so the transport must keep them and inject them into the headers it passes to core
on redelivery. Otherwise the 24 h cutoff in `DefaultRecoverabilityPolicy` never fires.

**Retry counting:** Core chooses between immediate retry, delayed retry and error from two counts the
transport supplies: immediate failures (an `ErrorContext` argument) and delayed retries performed (the
`NServiceBus.Retries` header). Without a copy, neither can be written to the message, so the spike, like the
transport today (`GooglePubSubMessageReceiver.cs:19-20`), keeps them in memory per instance, keyed on `MessageId`.
A crash resets them and a redelivery to another instance starts from zero, so a message can get more retries
than configured.

Pub/Sub's `delivery_attempt` is a counter kept by the service. It goes up on every delivery of the message,
whichever instance receives it, and survives restarts, so the transport can derive both counts from it.
It's only populated when the subscription has a dead-letter policy, which brings a dead-letter topic and
IAM roles with it. Details in an [appendix](#appendix-retry-counting-with-delivery_attempt).

| Scenario | Result |
|---|---|
| Default policy: 3 immediate + 2 delayed → error | ✅ Pass |
| Custom delay | ✅ Pass: 5.7 s for 5 s, 10.7 s for 10 s |
| `> 600 s` delay capped at 600 s | Not run (`[Explicit]`, takes 11 min) |
| Two pumps / scale-out | ✅ Pass, processed once |

**Verdict:** Best fit for delays ≤ 600 s. Simplest implementation. No extra infrastructure.
The "no copy" approach avoids the copy overhead. It keeps the `MessageToBeRetried` notification
only if the action derives from `DelayedRetry` (see above).

---

### A0 — Subscription `RetryPolicy` (not a viable strategy)

Set `subscription.RetryPolicy.MinimumBackoff = delay` and nack.
Delay is per-subscription, not per-message. All messages on that subscription share
the same backoff, which makes it useless as a general delayed-retry mechanism.
Observed: 5.5 s for a 5 s minimum backoff.

**Verdict:** Rejected. Not suitable.

---

### B — Republish-hop via relay topic

Schedule a delayed retry by publishing a copy of the message to a relay topic with
a `NServiceBus.RetryAt` header. A relay pump watches the relay subscription; when
`RetryAt` is in the past it republishes to the original input topic (with updated
retry headers). While waiting, the relay pump extends the ack deadline in ≤ 590 s hops.
Once a waiting message is older than `republishAfter` (6 days by default), the relay publishes it to the
relay topic again and acks the original. That starts a new retention window, so there's no upper limit on the delay.

**NServiceBus integration:** Standard copy approach — the pump publishes a copy, routes it
through the relay, and the relay republishes with `NServiceBus.Retries` + `NServiceBus.Retries.Timestamp`
already set. No "no copy" complexity required. Works with `MessageToBeRetried` notification.

**Limitations:**
- Requires one relay topic + subscription per endpoint (or a shared relay with routing headers)
- Relay pump adds operational complexity
- `ModifyAckDeadline` hops in the relay introduce ≤ 590 s granularity for very long delays
- **No safety net for expired messages.** A message that runs out of retention is deleted, not forwarded
  to a dead-letter topic, so the relay can't rely on a dead-letter policy to catch it. A dead-letter policy on the
  relay subscription is harmful anyway: the relay lets leases lapse every 590 s, so waiting messages would be
  forwarded after at most 100 hops (about 16 hours).
- **Retention has to be renewed.** Subscription retention (7 days by default, 31 days at most) counts from
  when the message was published to the relay, and neither extending the ack deadline nor catching the
  redelivery resets it. When it runs out, Pub/Sub drops the message without any error. The relay republishes
  before that, so `republishAfter` plus one hop must stay below the relay subscription's retention.
  Each republish costs one publish and one delivery.
- **Republishing isn't atomic.** A crash between the republish and the ack leaves two copies on the relay,
  and both are forwarded when due.
- **Every hop is a billed delivery.** The relay lets the ack deadline lapse and catches the redelivery, so a
  1-year delay is about 53,000 deliveries (see [Cost comparison](#cost-comparison)).

| Scenario | Result |
|---|---|
| Default policy: 3 immediate + 2 delayed → error | ✅ Pass |
| Custom delay | ✅ Pass: 11.1 s for 5 s, 16.8 s for 10 s. About 6 s late because the spike's relay extends the deadline by the remaining time plus 5 s and builds a publisher per forward, not because of Pub/Sub |
| Header fidelity (retry headers on republish) | ✅ Pass |
| Republish while waiting (scaled down: 2 s hops, republish after 3 s, 12 s delay) | ✅ Pass: 2 republishes, delivered after 13.8 s |
| Delay longer than relay retention (13 min with 10-min retention, `[Explicit]`) | ✅ Pass: 2 republishes, delivered after 13.1 min. Without republishing, a message is dropped at about 10 min |

**Verdict:** Viable for delays > 600 s with no upper limit, since the relay renews retention by republishing.
More moving parts than Strategy A, and every hop is a billed delivery.

---

### C — Dead-letter chain (rejected)

Use Pub/Sub's native dead-letter policy to drive retries:
1. Set `max_delivery_attempts = N` on the input subscription.
2. The dead-letter topic is the same as the input topic (loop-back), so after N nacks
   the message is "retried" by re-appearing on the input subscription.

**Why rejected:**
- Dead-letter topic = source topic fans out to ALL subscriptions on that topic —
  competing consumers on the same topic would all receive the dead-lettered message.
- Delay is controlled by the subscription's `RetryPolicy` (per-subscription, not per-message).
- `max_delivery_attempts` range is 5–100 — not flexible enough for NServiceBus retry policies.

These are design reasons. Dead-lettering and `delivery_attempt` themselves work (see [Pub/Sub behavior verified](#appendix-pubsub-behavior-verified)).

| Scenario | Result |
|---|---|
| `delivery_attempt` populated with a dead-letter policy | ✅ Pass |
| `RetryPolicy` delay is per subscription, not per message | ✅ Pass |

**Verdict:** Rejected as a general solution. Documents why the native DLQ approach doesn't fit.

---

### D — Cloud SQL / PostgreSQL poller

Store the message in a `delayed_messages` table on failure; a background poller picks up
rows past their `due_at` timestamp and republishes them to the original input topic.
Uses `FOR UPDATE SKIP LOCKED` for safe concurrent polling. The spike ran against a local
PostgreSQL 17 container rather than Cloud SQL.

**NServiceBus integration:** Standard copy approach with full header propagation.
Works with `MessageToBeRetried` notification and delayed-retry metrics.

**Limitations:**
- Requires Cloud SQL (Postgres) — additional infrastructure dependency.
- Adds latency proportional to the poll interval (default 1 s in the spike).
- Must handle transactional failure (message row written but Pub/Sub publish fails).

| Scenario | Result |
|---|---|
| Default policy: 3 immediate + 2 delayed → error | ✅ Pass |
| Custom delay | ✅ Pass: 6.6 s for 5 s with a 1 s poller |
| Dual-poller safety (`FOR UPDATE SKIP LOCKED`) | ✅ Pass — message processed exactly once |

**Verdict:** Viable for any delay length, no Pub/Sub-specific constraints.
Suitable if the project already depends on Cloud SQL. Adds operational overhead otherwise.

---

### E — Cloud Tasks

Enqueue a Cloud Tasks HTTP task scheduled at `now + delay`. The task calls the Pub/Sub
REST `:publish` endpoint to re-deliver the message to the input topic after the delay.

**Hard limit:** ~1 MB task payload vs Pub/Sub's 10,000,000-byte request limit.
The size guard in `StrategyE_CloudTasks.ScheduleDelayedRetry` throws
`InvalidOperationException` for bodies > 900 KB (leaving headroom for headers).

| Scenario | Result |
|---|---|
| Size cap detection (> 1 MB body) | ✅ Pass (no network call) |
| Default policy / custom delay | Not run against Cloud Tasks |

**Verdict:** Ruled out for now. Tasks are capped at about 1 MB, but Pub/Sub messages can be up
to 10 MB, and we don't want a claim check just for delayed delivery. The code and tests stay in
the spike in case that changes.

## Long delays: saga timeouts (requirement: at least 1 year)

Saga timeouts are delayed *sends*, so this requirement brings delayed delivery into scope.
Once the transport supports delayed delivery natively (`SupportsDelayedDelivery = true`),
NServiceBus core uses the same mechanism for delayed retries, so the transport needs one
mechanism for both. The custom "no copy" recoverability behavior is then optional.

**Status:** E (Cloud Tasks) and F (Firestore) are ruled out for now because both cap a
message at about 1 MB, against Pub/Sub's 10 MB. That leaves D (Cloud SQL) for delayed delivery.
The E and F analysis below is kept for reference.

### Hard limits that apply to a 1-year delay

| Limit | Value | Consequence |
|---|---|---|
| `ModifyAckDeadline` maximum | 600 s (confirmed) | Holding one lease for a year takes 52,560 extensions |
| Subscription message retention | 7 days by default, 31 days maximum (confirmed), counted from publish time | An unacked message is dropped silently when it reaches the subscription's retention, even if its lease is still being extended (confirmed). Anything held in Pub/Sub must be republished within that window |
| Cloud Tasks `scheduleTime` | 30 days ahead maximum | A 1-year delay needs 13 chained tasks |
| Cloud Tasks task size | about 1 MB | Large messages need a claim check (for example GCS) |
| Firestore document size | 1 MiB | Same as above |

The 600 s and retention limits were confirmed on a real project. The others come from training knowledge, not live docs.
Verify them before deciding.

### How each strategy handles a 1-year delay

| Strategy | Viable for 1 year? | Mechanism |
|---|---|---|
| A ModifyAckDeadline | No | Capped at 600 s, retries only (needs a received message to hold) |
| B Relay, nack loop (as spiked) | Not at scale | Redelivered every 600 s = 52,560 billed deliveries per message-year, plus a republish every 6 days to renew retention |
| B Relay, lease held | Risky | Relay pump keeps leases on every outstanding timeout, republishes every 6 days to stay within the default 7-day retention (60 republishes a year), or every 30 days with 31-day retention. 12 M outstanding leases in one process has not been tested; a crash redelivers every outstanding timeout at once |
| C Dead-letter chain | No | Already rejected |
| D Cloud SQL table | Yes | Row holds the message until due; no hops |
| E Cloud Tasks, chained | Ruled out (1 MB cap) | Task fires at most 30 days out, publishes to the input topic with a `DueAt` header, and the pump creates the next task if the message isn't due yet. 13 hops per year |
| F Firestore (not spiked) | Ruled out (1 MiB cap) | Like D, but serverless. No `SKIP LOCKED`, so competing pollers need transactions |

### Cost comparison

Assumptions: 10 KB messages, steady state (outstanding timeouts = timeouts scheduled per month × delay),
free tiers ignored. List prices from training knowledge, not checked against live pricing pages:
Pub/Sub $40/TiB of throughput; Cloud Tasks $0.40 per million operations; Firestore $0.06 / $0.18 / $0.02
per 100K reads / writes / deletes and $0.18/GiB-month; Cloud SQL Enterprise $0.0413 per vCPU-hour,
$0.007 per GB-hour, SSD $0.17/GB-month (doubled for HA), backups $0.08/GB-month. Compute for the relay
or poller process is not included, since it runs in the endpoint.

**What drives each approach's cost:**

| Approach | Status | Per timeout, 1-year delay | Grows with | Fixed cost |
|---|---|---|---|---|
| B relay, redelivery hops (as spiked) | Not at scale | ~$0.020: 53,451 hop deliveries + 60 republishes | Delay length (one billed delivery per 590 s) | — |
| B relay, lease held, republish every 6 days | Risky (untested at scale) | ~$0.000046: 60 republishes | Delay length (one republish per 6 days) | — |
| B relay, lease held, 31-day retention, republish every 30 days | Risky (untested at scale) | ~$0.000010, plus up to ~$0.000024 of storage if unacked messages past 7 days are billed (⚠) | Delay length | — |
| D Cloud SQL | Recommended | ~$0.0000007 (forward publish + delivery), plus ~$0.00006 of HA storage | Outstanding timeouts (storage) | Instance: ~$49/month single zone, ~$99 HA (1 vCPU); ~$99 / $197 at 2 vCPU |
| E Cloud Tasks, chained | Ruled out (1 MB cap) | ~$0.000020: 13 tasks, 26 hop events | Delay length (one task per 30 days) | — |
| F Firestore | Ruled out (1 MiB cap) | ~$0.000025: write, read, delete, a year of storage | Outstanding timeouts (storage) | Polling: ~$1.60/month per endpoint |

**Monthly cost, every timeout 1 year:**

| Timeouts scheduled/month | 10 K | 100 K | 1 M |
|---|---|---|---|
| Outstanding | 120 K | 1.2 M | 12 M |
| B relay, redelivery hops (as spiked) | ~$200 | ~$2,000 | ~$20,000 |
| B relay, lease held, republish every 6 days | ~$0.46 | ~$4.60 | ~$46 |
| B relay, lease held, republish every 30 days | ~$0.34 | ~$3.40 | ~$34 |
| D Cloud SQL, HA | ~$99 | ~$105 | ~$260 (2 vCPU) |
| D Cloud SQL, single zone | ~$50 | ~$53 | ~$136 (2 vCPU) |
| E Cloud Tasks, chained | ~$0.20 | ~$2.00 | ~$20 |
| F Firestore, 1 endpoint | ~$1.84 | ~$4.20 | ~$28 |

**Monthly cost, every timeout 1 day** (shows how much is fixed cost):

| Timeouts scheduled/month | 10 K | 100 K | 1 M |
|---|---|---|---|
| B relay, redelivery hops (as spiked) | ~$0.56 | ~$5.60 | ~$56 |
| B relay, lease held | ~$0.01 | ~$0.15 | ~$1.50 |
| D Cloud SQL, HA / single zone | ~$99 / $49 | ~$99 / $49 | ~$100 / $50 |
| E Cloud Tasks | ~$0.02 | ~$0.15 | ~$1.55 |
| F Firestore, 1 endpoint | ~$1.61 | ~$1.92 | ~$4.98 |

**Sensitivities:**

- **Lease extensions for the lease-held relay.** Holding a lease takes an extension about every 5 minutes,
  ~105,000 per timeout-year. These are believed unbilled (⚠ verify). If each extension request is billed at
  Pub/Sub's 1 KB minimum, that adds ~$3,900/month at 1 M timeouts/month unbatched, or ~$4 batched 1,000 to a request.
- **Pub/Sub storage past 7 days** only matters for the 30-day republish variant, and adds at most ~$24/month at 1 M/month.
- **Cloud SQL sizing.** The 1 vCPU instance is a guess for steady load; failure bursts without the hybrid may need more.

**Takeaways:**

- Cloud SQL is the most expensive option at every scale in these scenarios. Its cost is almost entirely the
  instance, so it barely changes with volume or delay length: ~$50–260/month.
- The cheap options are ruled out (E, F) or untested at scale (lease-held relay).
- The relay as spiked is the only option whose cost explodes with delay length: one billed delivery every 590 s
  per waiting message. If the relay is pursued, it has to hold leases instead of letting them lapse, which is
  about 400 times cheaper.
- For short delays every option except Cloud SQL costs a few dollars a month or less.

### Non-cost factors

| | D Cloud SQL | E Cloud Tasks | F Firestore |
|---|---|---|---|
| Maximum message size | Unlimited | ~1 MB (claim check above that) | 1 MiB (claim check above that) |
| Extra service for users to provision | Cloud SQL instance, network access, backups | Tasks queue, plus a service account allowed to publish | Firestore database |
| Firing burst limit | Poller batch size | ~500 dispatches/s per queue (⚠ verify) | Poller and transaction contention |
| Precedent in other transports | SQL Server and Azure Storage Queues (delayed-message table and poller) | SQS (hop chaining) | None |
| Validated in this spike | Yes, short delays only, against local PostgreSQL | Size cap only | No |

One risk applies to E (and to B): a hop message that arrives while the endpoint is down
for longer than the subscription's retention (7 days by default, at most 31) is dropped. Other messages on the transport have
the same exposure. D and F keep the timeout in storage until the endpoint polls again.

## Hybrid: no copy for delayed retries, Cloud SQL for delayed delivery

The transport declares `SupportsDelayedDelivery = true` and implements delayed delivery
(saga timeouts, `DelayDeliveryWith`, `DoNotDeliverBefore`) with D (Cloud SQL). On top of that,
it registers the no-copy recoverability feature from Strategy A:

- `DelayedRetry` with delay ≤ 600 s: the behavior replaces it with a subclass of `DelayedRetry`
  that calls the base method (which raises the retry notification), stores the delay and retry headers
  in `TransportTransaction`, and returns no routing contexts. The pump calls
  `ModifyAckDeadline(delay)` on the original message. No copy is made.
- `DelayedRetry` with delay > 600 s: the behavior leaves it alone. Core dispatches a copy with
  `DelayDeliveryWith`, which goes through the delayed-delivery mechanism like any other delayed send.

Because `SupportsDelayedDelivery = true`, `AdjustForTransportCapabilities` no longer rewrites
`DelayedRetry`, so the behavior sees the original action and can choose per message.
The ASB `FaultsDeadLetteringFeature` is the precedent for a transport-registered feature
that changes the recoverability action.

The NServiceBus default delayed-retry policy (3 retries, 10 s / 20 s / 30 s) is entirely below
600 s, so with default settings every delayed retry uses the no-copy path.

### What the hybrid gains

In dollars, very little. Making a copy through the delayed-delivery mechanism costs this much
extra per delayed retry, compared with `ModifyAckDeadline` (10 KB message):

| Copy goes through | Extra cost per delayed retry | Extra at 150 K delayed retries/month | Extra at 1.5 M delayed retries/month |
|---|---|---|---|
| D Cloud SQL | ~$0.0000004 (1 publish; DB ops are covered by the instance) | ~$0.06 | ~$0.60 |

So the hybrid's monthly bill is within a few dollars of the Cloud SQL figures above.
The real gains are elsewhere:

- **Failure bursts stay inside Pub/Sub.** Take a 1-hour downstream outage with 1,000 failing messages/s
  and 3 delayed retries each: 10.8 M delayed retries. Without the hybrid, every one is an
  INSERT and later a DELETE in Cloud SQL, about 3,000 inserts/s sustained, which a 1 vCPU
  instance probably can't handle (⚠ untested). With the hybrid, the burst becomes about
  3,000 `ModifyAckDeadline` calls/s, which can be batched.
- **Short retries keep working when Cloud SQL is down.** A database outage delays saga timeouts
  and long retries, but not retries of 600 s or less.
- **Smaller database.** The instance only has to be sized for delayed sends and long retries,
  not for failure bursts.
- **Crash-safe without extra state.** If the endpoint crashes during the delay, the ack deadline
  still expires on schedule and the message comes back. Only the in-memory retry counter is lost.

### What the hybrid costs

- **Two code paths** for delayed retries, chosen by delay, that both need building and testing.
- **Relying on `DelayedRetry` internals.** `OnMessageBeingRetried` and the delayed-retry metric
  only work on the no-copy path because the subclass calls `DelayedRetry.GetRoutingContexts` and
  discards the copy. That depends on undocumented behavior in core. A core change could silently
  stop the notification for short retries, so it needs an acceptance test, and ideally a supported
  hook in core.
- **The retry count is held in memory** on the no-copy path. A crash, or another instance
  picking up the redelivery, resets it, so a message can get more delayed retries than configured.
  `delivery_attempt` fixes this but requires a dead-letter policy on every input subscription.
- **The transport stamps the retry headers itself.** It has to inject `NServiceBus.Retries` and
  `NServiceBus.Retries.Timestamp` into the headers it passes to core. Otherwise the 24 h cutoff
  never fires, and a message that moves from the no-copy path to the copy path (a later retry over
  600 s) starts counting from zero.
- **Held retries show up as unacked backlog.** The subscription's oldest-unacked-message age
  includes messages waiting out their delay, which affects alerting.

### Precedent: delay caps in other transports

No other transport caps delayed retries specifically or uses a no-copy path for them.
In every one, a delayed retry is a copy sent through the transport's delayed delivery,
so it has the same limits as a delayed send. Checked against local clones of each `master` (September–October 2026):

| Transport | Delayed-delivery mechanism | Hard cap on delay |
|---|---|---|
| Amazon SQS | Native `DelaySeconds` up to 15 min; above that, a `-delay.fifo` queue that the transport re-hops in 15-min steps (`DelayedMessagesPump`) | None by default. With `disableUnrestrictedDelayedDelivery: true`, sends over 15 min throw at dispatch (`MessageDispatcher.cs`) |
| RabbitMQ | 28-level binary delay-exchange ladder | 2^28 − 1 s (about 8.5 years); throws at dispatch (`BasicPropertiesExtensions.cs`) |
| Azure Service Bus | Native `ScheduledEnqueueTime` | None in the transport |
| Azure Storage Queues | Delayed-message table plus poller | None in the transport |
| SQL Server / PostgreSQL | Delayed-message table plus poller | None in the transport |
| MSMQ | None (`supportsDelayedDelivery: false` on `master`) | Not applicable: core turns delayed retries into move-to-error |

The closest precedent for the hybrid is SQS: native per-message delay up to the service limit,
then transport-managed hops beyond it, so users don't see a cap. RabbitMQ shows that a cap far
above realistic saga timeouts, enforced by throwing at dispatch, is accepted.
ASB's `FaultsDeadLetteringFeature` rewrites `MoveToError`, not `DelayedRetry`, so the no-copy
retry path would be the first transport feature to change delayed retries.

### Precedent: other .NET messaging frameworks on Pub/Sub

Checked against each project's default branch on 2026-10-09 (MassTransit 2026-09-27, Wolverine 2026-10-08,
Brighter 2026-10-09). None of them implements per-message delays inside Pub/Sub.

| Framework | Pub/Sub transport | Delayed sends | Delayed retries |
|---|---|---|---|
| MassTransit | None | Not applicable. On SQS the transport sets `DelaySeconds` to `Math.Min(delay, 15 min)`, so longer delays are silently shortened (`QueueSendTransportContext.cs`). Longer delays need an external scheduler (Quartz or Hangfire, database-backed) | A delayed copy sent to the input queue through the transport's delay, the same copy approach as NServiceBus core (`DelayedMessageRedeliveryContext.cs`) |
| Wolverine | `Wolverine.Pubsub` | Not native (`InlinePubsubSender.SupportsNativeScheduledSend => false`). Scheduled envelopes are rerouted to Wolverine's durable local queue, which stores them in its message store database and polls them (`DestinationEndpoint.cs`) | Durable endpoints: stored as scheduled in the message store inbox. Buffered endpoints: an in-memory timer, lost if the process stops, because the Pub/Sub message was already acked on receipt (`BufferedReceiver.cs`) |
| Brighter | `Paramore.Brighter.MessagingGateway.GcpPubSub` | Delegated to a pluggable scheduler (`GcpMessageProducer.SendWithDelayAsync`). The default is in-memory timers (`InMemoryScheduler`), lost on restart. Durable options are Hangfire, Quartz or TickerQ. There is no Google Cloud scheduler, unlike its AWS (EventBridge Scheduler) and Azure (Service Bus scheduling) packages | `Requeue` ignores the per-message delay and sends `ModifyAckDeadline(0)`. The delay is the subscription's `RetryPolicy` minimum backoff (`RequeueDelay`), so one value per subscription, like the rejected Strategy A0 (`GcpPullMessageConsumer.cs`) |

Takeaways for this transport:

- Every framework that supports long delays without a broker feature uses a database: Wolverine's message store,
  or Quartz, Hangfire or TickerQ for Brighter and MassTransit. That matches Strategy D.
- No one uses a no-copy `ModifyAckDeadline` retry. Brighter's closest equivalent only supports a per-subscription delay.
- Two of them have silent or volatile behavior that NServiceBus should avoid: MassTransit shortens SQS delays over
  15 minutes without an error, and the in-memory defaults in Wolverine (buffered) and Brighter lose scheduled messages on restart.
- Brighter's bugfix note `0037-gcp-requeue-immediate-redelivery` found that a unary `Pull` cancelled by a short
  client deadline can swallow a redelivered message, which then waits a full ack deadline before it comes back.
  `MinimalPump` doesn't set a client deadline on `Pull`, but the transport implementation should avoid short
  client-side deadlines on `Pull` for the same reason.

Holding a lease longer than 600 s (repeated `ModifyAckDeadline` calls, up to the subscription's retention)
would keep more retries on the no-copy path. It wasn't chosen because a crash then redelivers
the message as soon as the current 600 s window ends, cutting the delay short.

## Follow-up decisions needed

1. **Which strategy to implement?**
   With saga timeouts of at least 1 year, A can't be the main mechanism (600 s cap). B has no upper limit
   now that it republishes, but as spiked it costs ~$20,000/month at 1 M timeouts/month, and the cheap
   lease-held variant is untested at scale. E and F are ruled out by the ~1 MB size cap. That leaves D (Cloud SQL) for delayed delivery, at a fixed
   floor of roughly $50–100/month per instance, rising to ~$136–260 at 12 M outstanding timeouts
   (see [Cost comparison](#cost-comparison)). Open questions for D:
   - one instance per endpoint, or shared across endpoints
   - how users provide the connection (private IP, Cloud SQL Auth Proxy, connection string)
   - long-delay test (hours, not seconds) and a burst test against a realistic Cloud SQL instance

   The remaining choice is whether to put the hybrid (no copy for retries ≤ 600 s) on top.
   It saves almost nothing in dollars, but keeps failure bursts out of Cloud SQL. In exchange,
   the no-copy path relies on undocumented behavior of `DelayedRetry.GetRoutingContexts` to keep
   `OnMessageBeingRetried` and the delayed-retry metric working.

2. **"No copy" vs copy approach for Strategy A?**
   The "no copy" path avoids the copy overhead and preserves `MessageId`. Subclassing
   `DelayedRetry` keeps the `MessageToBeRetried` event and the delayed-retry metric, at the cost
   of relying on undocumented core behavior. Decide whether to accept that, guarded by an
   acceptance test, or to ask the NServiceBus core team for a supported hook.

3. **`delivery_attempt` vs in-memory counter?**
   `delivery_attempt` is only populated when a dead-letter policy is set on the subscription.
   Adding a dead-letter policy to every input subscription is an infrastructure requirement, and the
   Pub/Sub service agent needs publisher and subscriber roles for forwarding to work.
   It counted 1–5 exactly for a single message. Accuracy under concurrency and
   redelivery after a crash hasn't been tested; Google describes it as best effort.
   Options: derive both counts from it, or only use it as a ceiling on the in-memory counts
   (see [Retry counting with `delivery_attempt`](#appendix-retry-counting-with-delivery_attempt)).

4. **`NServiceBus.Retries.Timestamp` for the 24 h cutoff**
   With Strategy A (no copy), the transport must stamp this header on the first delayed retry.
   Without it, the default recoverability policy's 24 h cutoff never fires and a failing message
   loops in delayed retries indefinitely.

5. **Header size.** The transport maps every header to an attribute, and Pub/Sub rejects values over
   1,024 bytes and more than 100 attributes. Fault headers with stack traces will hit this before
   any delayed-retry work does.

6. **Still untested for `ModifyAckDeadline`:** holding a deadline near 600 s, and many held messages
   on one subscription at once.

## Appendix: Running the tests

The tests run against the project in `SPIKE_GCP_PROJECT` using Application Default Credentials.
Every topic and subscription a test creates is deleted afterwards. Subscriptions also expire after
a day of inactivity, in case cleanup fails. A full run publishes a few hundred small messages
and about 20 MB in the size probe.

```bash
docker compose up -d postgres   # Strategy D's delayed-message table
gcloud auth application-default login
export SPIKE_GCP_PROJECT=<project-id>
# Only needed by the dead-letter probe, which grants the Pub/Sub service agent access to its own test resources.
export SPIKE_GCP_PROJECT_NUMBER=$(gcloud projects describe $SPIKE_GCP_PROJECT --format='value(projectNumber)')
dotnet test DelayedRetries.Spike.slnx --filter "Category=RealProjectProbe|Category=CapabilityProbe|Category=StrategyA|Category=StrategyB|Category=StrategyC|Category=StrategyD"
```

`RealProjectProbeTests.Retention_EndsMessagesKeptUnacked`, `RealProjectProbeTests.RetentionExpiry_IsNotDeadLettered` and
`StrategyBTests.DelayLongerThanRelayRetention_IsDelivered` are `[Explicit]`: each takes about 14–15 minutes and only runs when selected by name, for example
`--filter "FullyQualifiedName~Retention_EndsMessagesKeptUnacked"`.

The tests refuse to start if no project is configured. Running locally without a project is
described in an [appendix](#appendix-pubsub-emulator-limitations-and-quirks).

## Appendix: Pub/Sub behavior verified

**Limits** (`RealProjectProbeTests`):

| Check | Result |
|---|---|
| `ModifyAckDeadline` | 600 s accepted, 601 s rejected: "The ack deadline must be between 0 and 600 seconds" |
| Extended deadline while polling every 100 ms | Held: redelivered after 10.9 s for a 10 s deadline |
| Attribute value | 1,024 bytes accepted, 1,025 rejected |
| Attribute key | 256 bytes accepted, 257 rejected |
| Attributes per message | 100 accepted, 101 rejected |
| Message size | The limit is 10,000,000 bytes for the whole publish request, not 10 MiB. 10,000,000 bytes of data was rejected because the request came to 10,000,087 bytes |
| Subscription retention | 10 minutes to 31 days: 31 days accepted, 32 rejected ("must be between 10m and 744h") |
| Subscription retention vs expiry | Retention longer than the expiry TTL is rejected (7 days vs 1 day) |
| Retention ends unacked messages | With 10-minute retention, a message redelivered every minute (as in the Strategy B relay) was last delivered at age 10.2 min and never again. A message whose lease was extended every 20 s got no errors up to age 12.1 min, but never came back after a nack |
| Retention expiry and dead-lettering | Messages that run out of retention are deleted, not dead-lettered. With 10-minute retention and `max_delivery_attempts = 100`, neither a message with its lease held to age 12 min nor one never pulled reached the dead-letter topic; a control message nacked 5 times with `max_delivery_attempts = 5` did |

The attribute limits matter before the size limit does: the transport copies every NServiceBus header
into an attribute, so a header over 1,024 bytes, such as a stack trace in fault headers, fails to publish.

**Capabilities** (`PubSubCapabilityProbeTests`):

| Capability | Result |
|---|---|
| Redelivery after `ModifyAckDeadline` expires | Works |
| Subscription `RetryPolicy` minimum backoff (5 s) | Applied on every nack: redelivered after 5.5 s, 5.9 s, 5.9 s |
| `delivery_attempt` with a dead-letter policy | Counted 1, 2, 3, 4, 5 for a single message |
| Dead-letter forwarding | After `max_delivery_attempts = 5` the message was forwarded, carrying `CloudPubSubDeadLetterSourceDeliveryCount = 5`, `CloudPubSubDeadLetterSourceSubscription`, `CloudPubSubDeadLetterSourceSubscriptionProject` and `CloudPubSubDeadLetterSourceTopicPublishTime` |
| Dead-letter permissions | Forwarding only works after granting the Pub/Sub service agent publisher on the dead-letter topic and subscriber on the source subscription |
| Dead-letter topic equal to the source topic | Accepted |
| Immediate redelivery after a nack | 0.6–3.1 s per nack |

Publishing worked even though the test project has no billing account linked.

## Appendix: Retry notification and metric in NServiceBus core

Line references are to NServiceBus `master` as of 2026-10-01.

Core raises `MessageToBeRetried` (which feeds `OnMessageBeingRetried`) from inside
`DelayedRetry.GetRoutingContexts` (`DelayedRetry.cs:45-57`). `RecoverabilityRoutingConnector`
records the delayed-retry metric only when the action `is DelayedRetry` (`RecoverabilityRoutingConnector.cs:40-43`).
Both `MessageToBeRetried` and `IRecoverabilityActionContextNotifications` are internal, so an action
that derives straight from `RecoverabilityAction` can't raise the event and doesn't count in the metric.

The no-copy action can instead derive from `DelayedRetry`. The class isn't sealed, its constructor is
`protected internal`, and `GetRoutingContexts` can be overridden. The override calls
`base.GetRoutingContexts`, which raises the event, logs the usual warning and builds the copy with
`NServiceBus.Retries` and `NServiceBus.Retries.Timestamp` set. It reads those values and the delay
from the copy, stores them in `TransportTransaction`, and returns no routing contexts, so nothing is dispatched.
The metric is recorded because the action is still a `DelayedRetry`. Caveats:
- It relies on side effects of the base method that aren't a documented contract.
- It allocates a copy of the headers that is thrown away.
- It only works with `SupportsDelayedDelivery = true`. Otherwise core never produces a `DelayedRetry`.
- Not spiked.

## Appendix: Retry counting with `delivery_attempt`

### Why in-memory counts drift

- **Restarts and crashes** lose the counts, so the message starts its retries again. A message that crashes the
  process is never counted at all and is redelivered indefinitely.
- **Scale-out:** each instance counts on its own, and a redelivery can go to any instance. With 4 instances and
  3 immediate retries, a message can be tried up to 4 times as often before anything moves it on. On the no-copy
  path the delayed-retry count drifts the same way.
- **Leftover entries:** an instance only removes a count when it handles the message to the end, so counts for
  messages finished elsewhere stay in memory.

### How `delivery_attempt` fixes it

Pub/Sub increments `delivery_attempt` on every delivery: after a nack, after an ack deadline expires (including
a no-copy delayed retry) and after a subscriber crashes. The value is the same whichever instance receives the
message. On the real project it counted 1, 2, 3, 4, 5 for a single message.

On the no-copy path a message keeps its identity through all its retries, so with `N` immediate retries
configured, every round of attempts is `N + 1` deliveries long, and with `a = delivery_attempt`:

- immediate failures in the current round = `((a - 1) mod (N + 1)) + 1`
- delayed retries performed = `(a - 1) div (N + 1)`

For the default policy (`N = 3`, 3 delayed retries): attempts 1–4 are the first round, attempt 4 schedules
delayed retry 1, attempts 5–8 are the second round, and attempt 16 moves the message to the error queue.

On the copy path (delays over 600 s in the hybrid), the copy is a new Pub/Sub message, so `delivery_attempt`
starts again at 1. Immediate failures are then just `delivery_attempt`, and the delayed count comes from the
`NServiceBus.Retries` header core writes on the copy.

### Limitations

- **The mapping assumes the default policy's fixed rounds.** The transport needs the configured number of
  immediate retries, which it isn't given today. A custom recoverability policy that varies the number of
  immediate retries makes the derived counts wrong, not just imprecise.
- **A simpler use** is a ceiling: keep the in-memory counts, and move a message to the error queue once
  `delivery_attempt` exceeds the total budget, `(immediate + 1) × (delayed + 1)` deliveries (16 by default).
  That stops crash loops and scale-out drift without depending on the policy's shape.
- **`max_delivery_attempts` must stay above the budget.** It can be 5–100. Below the budget, Pub/Sub forwards
  the message to the dead-letter topic before NServiceBus moves it to the error queue. Policies with more than
  100 deliveries in total can't rely on it.
- **Every input subscription needs a dead-letter topic**, and the Pub/Sub service agent needs publisher on that
  topic and subscriber on the subscription. Pointing the dead-letter topic at the error queue would act as a
  safety net, but forwarded messages lack NServiceBus's fault headers.
- **Best effort.** Google documents `delivery_attempt` as best effort. It was exact for one message here;
  concurrency and redelivery after a crash are untested.

## Appendix: Pub/Sub emulator limitations and quirks

The spike was first developed against the Pub/Sub emulator
(`gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators`) and a community Cloud Tasks emulator,
then re-run against a real project. Results from the emulator differ from the real service in
these ways, so emulator runs are useful for functional checks but not for limits or timing.

### Running against the emulator

```bash
docker compose up -d
PUBSUB_EMULATOR_HOST=localhost:8681 dotnet test DelayedRetries.Spike.slnx
```

Docker Compose starts:
- **pubsub** on host port 8681 (8085 inside the Compose network)
- **postgres** on port 5433 (Strategy D)
- **cloud-tasks** on port 8123 (Strategy E)

`RealProjectProbeTests` and `PubSubCapabilityProbeTests` also run against the emulator, and log
whether a result came from it. `PubSubCapabilityProbeTests.Emulator_ServesRestPublishEndpoint` only runs there.

### Behavior that differs from the real service

| Area | Emulator | Real project |
|---|---|---|
| `ModifyAckDeadline` over 600 s | Accepted (601 s) | Rejected |
| Attribute value / key size | 1,025-byte values and 257-byte keys accepted | Limits 1,024 / 256 bytes |
| Attributes per message | 101 accepted | Limit 100 |
| Message size | 10,485,760 bytes of data accepted | Limit 10,000,000 bytes per request |
| Retention longer than the subscription's expiry TTL | Accepted | Rejected |
| `RetryPolicy` minimum backoff (5 s) | Skipped on the first nack (0.0 s), applied afterwards (6.0 s, 6.0 s) | Applied every time (5.5–5.9 s) |
| Redelivery after a nack | Immediate | 0.6–3.1 s |
| Dead-lettered message attributes | None added | `CloudPubSubDeadLetterSource*` attributes added |
| Dead-letter permissions | Not needed | Pub/Sub service agent needs publisher and subscriber roles |

Matching behavior: redelivery after `ModifyAckDeadline` expires, holding an extended deadline during
tight polling, `delivery_attempt` counting, dead-letter forwarding, and accepting a dead-letter topic
equal to the source topic. The emulator also serves the REST `:publish` endpoint.

### Setup quirks

- **Port clash with `gcloud auth login`.** gcloud's OAuth callback listens on `127.0.0.1:8085`.
  With the emulator published on host port 8085, the browser resolves `localhost` to `::1`, the redirect
  reaches the emulator (which answers `Ok`), and the login hangs. The emulator is published on host port 8681 for this reason.
- **No `nc` in the emulator image.** Health checks use bash's `/dev/tcp` instead.
- **Cloud Tasks emulator.** No pre-built image is publicly pullable from `ghcr.io` or Docker Hub, so
  `cloud-tasks-emulator/Dockerfile` builds one from the GitHub release binary (named `emulator` inside the tarball).
  It binds to `localhost` unless started with `-host 0.0.0.0`.
- **Cloud Tasks dispatch across containers.** The Cloud Tasks emulator delivers HTTP tasks to the URL in the
  task. From inside its container, the test's `localhost` URL points at itself, not the Pub/Sub emulator, so
  Strategy E's end-to-end tests are `[Explicit]` and need `PUBSUB_REST_ENDPOINT=http://pubsub:8085` with the
  test runner inside the Compose network.
