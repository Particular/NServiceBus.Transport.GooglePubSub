# delivery_attempt spike experiments

Experiments for the [delivery_attempt and dead-letter spike](../../docs/appendices/delivery-attempt-dead-letter-spike.md). The code is not part of the transport build and is not meant for reuse.

## Requirements

- Application Default Credentials for an account that can create topics and subscriptions and set their IAM policies
- A Google Cloud project dedicated to testing

## Running

1. Set the environment variables:

   ```shell
   export SPIKE_PROJECT=<project-id>
   export SPIKE_PROJECT_NUMBER=$(gcloud projects describe $SPIKE_PROJECT --format='value(projectNumber)')
   export SPIKE_RUN=<short-run-id>
   ```

2. Run a command:

   ```shell
   dotnet run -c Release -- <command>
   ```

3. Delete every resource the experiments created:

   ```shell
   dotnet run -c Release -- cleanup spike-da-
   ```

Resource names start with `spike-da-<run>-`. `SPIKE_PROJECT_NUMBER` builds the Pub/Sub service agent's identity and is never printed. To run against the emulator, set `PUBSUB_EMULATOR_HOST` and any `SPIKE_PROJECT`. The experiments skip IAM calls there.

| Command | Question | Duration |
|---|---|---|
| `events` | Which events increment `delivery_attempt` | About 3 minutes |
| `expiry` | Which ack deadline expirations count. `SPIKE_EXPIRY_OPEN_ONLY=1` runs only the open-stream variants for up to 20 minutes. | Up to 24 minutes |
| `limits` | Allowed values of `max_delivery_attempts`, behavior at the limit, missing roles | About 3 minutes |
| `retention` | Whether expired messages are dead-lettered | About 13 minutes |
| `update` | When an added dead-letter policy takes effect. Configure with `SPIKE_UPDATE_MAX`, `SPIKE_UPDATE_MINUTES`, `SPIKE_RECONNECT_AFTER_UPDATE`, and `SPIKE_GAP_SECONDS`. | 6 minutes by default |
| `load-setup`, `load-worker <name> <seconds>`, `load-publish <count>`, `load-analyze <csv files>`, `load-dlt` | Consistency across processes. Start several workers as separate processes with the same `SPIKE_RUN` and `SPIKE_OUT`, then publish. `SPIKE_PLANS` selects the completion plans. | As configured |
| `create-plain <name>`, `set-dlp <subscription> <dead-letter topic> <max>`, `nack-loop <subscription> <count>`, `drain <subscriptions>` | Manual steps for the update follow-ups | Seconds |
| `endpoint-prepare` | Creates the input subscription with a dead-letter policy for `DeliveryAttempt.Endpoint` | Seconds |

## Endpoint runs

[`DeliveryAttempt.Endpoint`](../DeliveryAttempt.Endpoint) runs a real endpoint whose handler always fails. It depends on the measurement log line in `SubscriptionPump` on the spike branch.

1. Run `endpoint-prepare` with `SPIKE_RUN` set.
2. Set `SPIKE_ENDPOINT=spike-da-<run>-ep`.
3. Start each instance with `dotnet run -c Release -- <instance> <seconds> [messages to send]`.
4. Summarize the logs with [`../scripts/e2e-report.py`](../scripts/e2e-report.py) or [`../scripts/e2e-two-instances.py`](../scripts/e2e-two-instances.py).

The `measurements` folder holds the output of the runs in the findings.