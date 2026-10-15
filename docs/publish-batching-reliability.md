# Publish batching and message reliability

This summarizes how Pub/Sub's internal publish batching works, and why it does not put outgoing messages at risk of being lost. It records what was verified against the `Google.Cloud.PubSub.V1` client source, not a decision; see [`decisions/`](decisions/) for those.

## How the batching works

`PublisherClient.PublishAsync` does not send each message as its own RPC. It adds the message to an in-memory batch for its destination topic and returns a `Task` tied to that batch's completion, not to the message being queued. The batch flushes - triggering one real `Publish` RPC for every message currently in it - when either its message-count/byte-size threshold is reached, or a per-batch delay timer elapses (10ms by default; `GooglePubSubTransportOptions.MaxOutstandingMessages`/`MaxOutstandingBytes`/`PublishDelay`, documented in [`configuration.md`](configuration.md#connection-model), control these). `GooglePubSubMessageDispatcher` keeps one `PublisherClient` per destination topic for the dispatcher's lifetime, so this batching can also coalesce messages from separate `Dispatch` calls that land close together in time, not only the operations within one call.

The important property for reliability is that `PublishAsync`'s returned `Task` only completes once its batch's RPC has actually completed, successfully or not. In [`PublisherClientImpl.cs`](https://github.com/googleapis/google-cloud-dotnet/blob/1547297229b3c5bc287e538f745cd40e57f77a83/apis/Google.Cloud.PubSub.V1/Google.Cloud.PubSub.V1/PublisherClientImpl.cs):

```csharp
// Awaits until batch is sent and response received.
IList<string> ids = await _taskHelper.ConfigureAwait(batchTask);  // L264
```

`batchTask` is a `TaskCompletionSource<IList<string>>` resolved in exactly one place, after the real RPC returns:

```csharp
var publishTask = client.PublishAsync(TopicName, batch.Messages, callSettings);  // L485
...
case TaskStatus.RanToCompletion:
    postLockAction = () => batch.BatchCompletion.SetResult(response.MessageIds);  // L499
    break;
...
case TaskStatus.Faulted:
    ...
    postLockAction = () => batch.BatchCompletion.SetException(publishTask.Exception.InnerExceptions);  // L531
```

A genuine publish failure, after GAX's own built-in retry policy for transient errors is exhausted, faults every `PublishAsync` call waiting on that batch. Nothing about this is specific to batching failing silently: the failure path is symmetrical with the success path, both resolved from the one real RPC outcome.

```mermaid
sequenceDiagram
    participant Dispatch
    participant PublishAsync as PublishAsync (per message)
    participant Batch as Shared batch (per destination)
    participant PubSub as Pub/Sub Publish RPC
    participant Handler as HandleMessage

    Dispatch->>PublishAsync: call, per outgoing message
    PublishAsync->>Batch: add message, await BatchCompletion
    Note over Batch: holds until count/byte threshold<br/>or delay timer elapses
    Batch->>PubSub: one RPC for the whole batch
    alt RPC succeeds
        PubSub-->>Batch: message IDs
        Batch-->>PublishAsync: BatchCompletion.SetResult
        PublishAsync-->>Dispatch: Task completes
        Dispatch-->>Handler: Dispatch returns
        Handler->>Handler: ack incoming message
    else RPC fails
        PubSub-->>Batch: error
        Batch-->>PublishAsync: BatchCompletion.SetException
        PublishAsync-->>Dispatch: Task faults
        Dispatch-->>Handler: Dispatch throws
        Handler->>Handler: no ack - recoverability retries the whole handler
    end
```

## Why this does not cause message loss

`GooglePubSubMessageDispatcher.Dispatch` awaits every `Send`/`Publish` call via `Task.WhenAll`, and each of those awaits a `PublishAsync` call whose `Task` is wired to the real RPC outcome as shown above. `Dispatch` cannot return successfully unless every message it submitted was genuinely accepted by Pub/Sub. `GooglePubSubMessageReceiver.HandleMessage` only acknowledges the *incoming* message after the full pipeline, including `Dispatch`, completes successfully. So there is no window in which an outgoing message is treated as sent while it was actually still batched, unsent, or failed - a failed publish prevents the incoming message's ack, and NServiceBus's recoverability reruns the whole handler, publish included.

Two further scenarios were checked:

- **Process crash while a batch is unflushed or its RPC is in flight.** `Dispatch` never returns in this case, so the incoming message is never acked and is redelivered once its lease expires. The entire handler, including the publish, runs again - standard at-least-once behavior, not loss. The mirror case - a publish that completed on the server a moment before the crash gets resent on redelivery - is a duplicate, not a loss, and is the same risk any NServiceBus transport carries without the Outbox feature; see [`2026-10-14-exactly-once-delivery.md`](decisions/2026-10-14-exactly-once-delivery.md) for how NServiceBus's idempotency model already accounts for this independently of what the transport guarantees.
- **Graceful shutdown.** `GooglePubSubMessageDispatcher.ShutdownAsync` calls `PublisherClient.ShutdownAsync` on every cached client, which forces any still-open batch to send and waits for it rather than discarding it. This investigation did find one real gap here, now fixed: `GooglePubSubTransportInfrastructure.Shutdown` previously stopped receivers and shut the dispatcher down *concurrently*. An in-flight handler being drained by `StopReceive` could still call `Dispatch` while `dispatcher.ShutdownAsync` was shutting down the same `PublisherClient`, which throws `InvalidOperationException("Publisher already shutdown, cannot use")` rather than losing the message - that message's processing would simply fail and retry, not be lost - but the failure itself was avoidable. `Shutdown` now stops all receivers and waits for every in-flight handler to finish first, then shuts the dispatcher down, removing the race.

## Conclusion

No path was found where a message is lost: every reliability-relevant transition (batch flush, RPC failure, process crash, shutdown) either keeps the outgoing message pending until it is genuinely confirmed, or prevents the incoming message's acknowledgment so the whole handler is retried. The one risk that does exist - a duplicate publish after a crash or redelivery - is the ordinary at-least-once duplicate risk NServiceBus already expects every transport to carry, addressed by idempotent handlers or the Outbox feature rather than by the transport itself.
