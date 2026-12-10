# Load testing

`NServiceBus.Transport.GooglePubSub.LoadTests` is a console app that runs one endpoint under load against real Pub/Sub and checks that the transport stays correct and stable. It checks behavior, not throughput: the numbers depend on the machine and network that run it, while the checks hold on any of them.

## What a run does

1. Starts one endpoint, `LoadTest`, with installers enabled, through `AddNServiceBusEndpoint`.
2. With `--event-types n`, publishes one event of each of `n` event types that it generates at run time and handles, and waits until every type is handled. Auto-subscribe subscribes the endpoint to all of them at startup, so the startup time shows the cost of subscribing to many events.
3. Sends messages to itself, each with a sequence number. Even numbers are published as `LoadEvent`, so they travel through an event topic. Odd numbers go through `SendLocal` as `LoadCommand`, so they travel through the endpoint's input topic.
4. Records, for each sequence number, whether the send succeeded and how often the handler completed.
5. Waits until every sent message is handled, then waits `--linger-seconds` more to catch late duplicates.
6. Stops the endpoint.
7. Starts the endpoint a second time, then stops it. Every topic and subscription exists by then, so the restart time shows what a start costs after the first deployment.
8. Writes the report, and deletes every topic and subscription whose name starts with the run's prefix.

Each run uses its own `ResourceNamePrefix`, `lt` followed by the UTC time as `MMddHHmmss` and `-`, so runs never share resources.

## Modes

| Mode | Load |
|---|---|
| `steady` | `--rate` messages per second for `--duration-seconds`. Sends are paced by elapsed time, so a slow send does not lower the offered rate. |
| `burst` | `--count` messages sent as fast as `--max-in-flight-sends` allows, then drained. |

`--failure-percent n` makes the handler throw on the first attempt for `n` of every 100 sequence numbers. The endpoint allows no immediate retries and one delayed retry of 10 seconds, so every injected failure must recover through the transport's ack-deadline delayed retry. [Delay retries by setting the ack deadline of the received message](decisions/2026-10-15-delayed-retries-ack-deadline.md) explains that mechanism.

## Checks

| Check | Passes when |
|---|---|
| All sends succeeded | No `Publish` or `SendLocal` call threw. |
| Nothing missing | Every message whose send succeeded was handled. |
| Duplicates rare | At most 0.1% of sent messages were handled more than once. Pub/Sub delivers at least once, so some duplicates are expected. |
| Backlog drained | Every sent message was handled before `--stall-timeout-seconds` passed without progress. |
| No critical errors | The endpoint raised no critical error. |
| No error log entries | No logger wrote an entry at `Error` or above. |
| Event types delivered | `--event-types` only. An event of every generated type was handled within `--stall-timeout-seconds`. |
| Memory flat | `steady` only. Ignoring the first fifth of the producing phase, the average working set in the last third is at most 25% plus 64 MB above the average in the first third. |

The app exits with code 0 when every check passes and 1 otherwise.

## Run it

Use a Google Cloud project dedicated to load testing. Pub/Sub's administrator quota applies to each project, and [Testing and CI](testing.md#pubsub-quota) describes how CI already shares one project's quota.

1. Enable the Pub/Sub API in the project.
2. Sign in with Application Default Credentials, using an account that can create and delete topics and subscriptions in the project:

   ```powershell
   gcloud auth application-default login
   ```

3. Build the app in `src`:

   ```powershell
   dotnet build NServiceBus.Transport.GooglePubSub.LoadTests -c Release
   ```

4. Run it from `src/NServiceBus.Transport.GooglePubSub.LoadTests`:

   ```powershell
   dotnet run -c Release --no-build -- --project <project-id> --mode steady --rate 500 --duration-seconds 1800
   ```

### Options

The app rejects an unknown option or a value out of range before it starts the endpoint.

| Option | Default | Meaning |
|---|---|---|
| `--project` | `GOOGLE_CLOUD_PROJECT` | Google Cloud project ID |
| `--mode` | `steady` | `steady` or `burst` |
| `--rate` | 500 | Messages per second in `steady` mode |
| `--duration-seconds` | 1800 | Length of the producing phase in `steady` mode |
| `--count` | 100000 | Messages in `burst` mode |
| `--failure-percent` | 0 | Share of sequence numbers whose first attempt throws |
| `--concurrency` | NServiceBus default | `LimitMessageProcessingConcurrencyTo` value |
| `--max-in-flight-sends` | 2000 | Sends that may be awaiting completion at once |
| `--stall-timeout-seconds` | 300 | Time without progress after which draining gives up |
| `--linger-seconds` | 30 | Time to wait after draining for late duplicates |
| `--event-types` | 0 | Number of extra event types the endpoint subscribes to |
| `--output` | `results` | Directory for the JSON report |
| `--keep-resources` | off | Skip deleting the run's topics and subscriptions |

## Output

Every 5 seconds the app prints messages sent and handled, the backlog between them, the working set, the managed heap, and the thread count. Warnings and errors print as they happen, except the delayed-retry warnings that injected failures cause.

At the end it prints each check with its result, then the counts, startup, stop, and restart times, handling latency, and every warning and error grouped by logger category, level, and event ID when the entry has one. It writes the same data, including every 5-second sample, to `<output>/<prefix>-<mode>.json`. The `results` directory is ignored by Git.

Latency is measured from the send call to the handler, on one machine, and excludes messages with injected failures.
