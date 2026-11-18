# Carry headers that exceed Pub/Sub attribute limits in the message body

## Context

The dispatcher writes each NServiceBus header as a Pub/Sub message attribute. Google Cloud Pub/Sub [limits attributes](https://cloud.google.com/pubsub/quotas) to 100 per message, 256 bytes per name, and 1,024 bytes per value. A publish that exceeds a limit fails with `INVALID_ARGUMENT`. `PublisherClient` batches messages from concurrent dispatches into one request, so the rejection also fails unrelated messages in the same batch. In tests against Pub/Sub, a valid message published at the same time as one with a 1,025-byte value failed with the same error in four of four runs, and the subscription received neither message. The Pub/Sub emulator does not enforce the limits, so tests against it do not show the failure.

NServiceBus and other Particular components set headers that can exceed the limits:

| Header | Set by | Limit exceeded | Can it be shortened? |
|---|---|---|---|
| `NServiceBus.EnclosedMessageTypes` | Core, every message | Value | No. Core resolves every type it can, so a receiver that knows only a base type or interface needs the whole list. |
| `NServiceBus.ExceptionInfo.StackTrace` | Core, move to error queue | Value | Only with loss. `Exception.ToString()` has no length limit. |
| `NServiceBus.ExceptionInfo.Message` | Core, move to error queue | Value | Only with loss. Up to 16,384 characters. |
| `NServiceBus.ExceptionInfo.Data.*` | Core, move to error queue | Name and value | No for names. The name comes from `Exception.Data` keys, which application and third-party code control. |
| `NServiceBus.MessagingBridge.ExceptionInfo.*` | Messaging Bridge, failed transfer | Name and value | As for the core fault headers. |
| `baggage` | Core, OpenTelemetry | Value | No. [W3C Baggage](https://www.w3.org/TR/baggage/#limits) requires platforms to propagate at least 8,192 bytes and allows dropping only whole entries above that. |

The length of `EnclosedMessageTypes` depends on namespaces, assembly names, versions, and signing. One assembly-qualified name takes about 110 bytes with short names, so 9 types fit in a value. With a nested type and a signed assembly, a name takes about 190 bytes, so 5 types fit. No limit on the number of types holds for every system.

Core sets the fault headers when it moves a message to the error queue. If that publish fails, `MessageProcessor` raises a critical error and nacks the message, so it returns to the subscription and fails again until subscription retention expires. [NServiceBus #5764](https://github.com/Particular/NServiceBus/issues/5764) reports the same loop for Azure Service Bus. It was not reproduced on this transport.

ServiceControl, ServicePulse, and the Messaging Bridge read headers through the transport's receiver. Where a header traveled is visible only to readers of raw Pub/Sub messages, such as the Cloud console or a consumer that does not use NServiceBus. These readers depend on the headers' content:

- ServiceControl groups failures by exception type plus the first stack frame it parses from `NServiceBus.ExceptionInfo.StackTrace`. A failure with no parsable frame goes into the group `<ExceptionType>: No stacktrace`, together with every other failure of that type.
- ServicePulse shows the stack trace and includes it in the message export.
- ServicePulse's edit and retry lets a user lengthen any unlocked header, including `EnclosedMessageTypes`, `baggage`, and custom headers. ServiceControl sends the edited message through the transport's dispatcher, and adds headers of its own that count toward the 100-attribute limit.
- The Messaging Bridge copies headers to the target transport unchanged, except for address headers. A header that this transport shortens stays shortened on every transport downstream.

ServiceControl has no Pub/Sub adapter yet; [ServiceControl #6088](https://github.com/Particular/ServiceControl/issues/6088) adds one. Each ServiceControl adapter wraps the transport package, so the adapter reads headers through this transport's receiver.

Other Particular transports handle large headers differently:

| Transport | Handling |
|---|---|
| Azure Service Bus | Shortens `ExceptionInfo.StackTrace` and `ExceptionInfo.Message` to 32,767 minus 2,048 bytes ([NServiceBus.Transport.AzureServiceBus #1457](https://github.com/Particular/NServiceBus.Transport.AzureServiceBus/pull/1457)). Keeps the start, cuts on a character boundary, and adds no marker. |
| RabbitMQ | Writes all headers unchanged. |
| Amazon SQS | Carries all headers in the body by default. Without wrapping, writes all headers as one JSON message attribute. |
| SQL Server | Applies no limits beyond core's 16,384-character cut on `Message`. |
| IBM MQ | Escapes header names to meet MQ property rules. Applies no limit to values. |

## Decision

The dispatcher writes every header that fits as an attribute and carries the rest in the message body. This behavior is always on.

- A header fits when its name is at most 256 bytes and its value at most 1,024 bytes, both in UTF-8, and an attribute is free.
- When a header does not fit, `Data` starts with the headers that do not fit, as a UTF-8 JSON object, followed by the body. The attribute `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` holds the length of the JSON in bytes.
- A message whose headers all fit has no overflow attribute, and its `Data` is the body. The dispatcher fills all 100 attributes in that case. It moves the 100th attribute into overflow only when another header overflows, to free an attribute for the overflow length.
- The transport reserves the name `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength`. The dispatcher throws for a message with a header of that name.
- The dispatcher drops headers with empty or null values before it chooses between attributes and overflow, so such a header is missing on every path.
- The receiver always reads overflow when the attribute is present.

[Message headers](../message-headers.md) describes the format for contributors.

Implemented in [pull request #41](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/41) and [pull request #46](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/46).

## Consequences

- No header fails a publish because of attribute limits, so no header fails the other messages in its batch. A message with long fault headers reaches the error queue. `When_sending_headers_exceeding_attribute_limits` covers values, names, attribute count, and a valid message in the same batch. It runs only against Pub/Sub, because the emulator does not enforce the limits.
- No header loses data. ServicePulse shows the full stack trace, and ServiceControl groups failures by the real first frame. `EnclosedMessageTypes`, `baggage`, and values that a user lengthened in ServicePulse's edit and retry arrive complete.
- When a header overflows, `Data` is not the body. A consumer that reads the subscription without NServiceBus must apply the rule in [Message headers](../message-headers.md). The overflow attribute marks every such message, so a consumer can detect it. Most overflow comes from headers the developer did not write: fault headers, which reach only the error queue, and `EnclosedMessageTypes` for a large message hierarchy, which can appear on any message. Documenting the format for such consumers on docs.particular.net is follow-up work.
- Where a header travels depends on the message. The same header can be an attribute in one message and overflow in another, for example after an edit in ServicePulse. A consumer of raw messages cannot rely on finding any NServiceBus header in the attributes.
- Pub/Sub features that read attributes or `Data` do not see overflow as headers. A subscription filter cannot match a header in overflow. A topic schema would reject `Data` that starts with the overflow JSON. BigQuery and Cloud Storage subscriptions write the JSON as part of the data. The transport creates no filters or schemas; this affects only subscriptions and topics configured outside the transport.
- The format is a wire contract between endpoints, and between transport versions for messages in flight. A change to the format needs a receiver that reads both formats until no old messages remain. The overflow attribute name identifies the format, so a new format needs a new attribute name.
- Overflow JSON adds to the message size. Pub/Sub [limits a publish request](https://cloud.google.com/pubsub/quotas) to 10,000,000 bytes. The dispatcher does not check that limit, so a message whose body and overflow headers exceed it fails to publish. A stack trace of several kilobytes is small against that limit, so this is accepted.
- When the 100th attribute moves into overflow, which header moves depends on the order of the header dictionary. Every reader through the receiver gets the header either way, so this is accepted.

## Alternative approaches

### Shorten known headers to fit, as the Azure Service Bus transport does

The Azure Service Bus transport shortens fault headers to about 30 KB. At Pub/Sub's 1,024 bytes, the start of the stack trace repeats the exception type and message, and a message longer than about 1 KB leaves no frames. ServiceControl then puts the failure in the `No stacktrace` group. It is not known how ServiceControl's frame parser handles a frame cut in the middle. A frame with a file path and line number takes about 100 to 250 bytes, so only a few fit, and the innermost frames are usually framework code rather than the handler. Shortening also does not cover `EnclosedMessageTypes`, `baggage`, or long `Data.*` names, which cannot be shortened without breaking their readers. It would also cut a value that a user lengthened in ServicePulse without telling them. Rejected.

### Carry all headers in the body, as the Amazon SQS transport does by default

One format for every message would be simpler for a consumer outside NServiceBus to read, and would make where a header travels predictable. Every message would then need unwrapping, including the large majority whose headers fit, and no message would be a plain Pub/Sub message with its headers as attributes. Rejected so that the common case stays a plain Pub/Sub message.

### Write all headers as one JSON attribute, as the Amazon SQS transport does without wrapping

One attribute would hold every header, so the attribute count would never run out. That attribute has the same 1,024-byte value limit, so it fails sooner than separate attributes do. Rejected.

### Add an option to disable overflow

With overflow disabled, a header that does not fit has three possible outcomes, and each is worse than overflow:

- Send it anyway. Pub/Sub rejects the publish and fails every other message in the batch.
- Throw before sending. The batch is safe, but the move to the error queue fails, and the message returns until retention expires. Fault headers are the most common overflow, so this is the common case.
- Shorten or drop it. Data is lost, as described for the stack trace, `EnclosedMessageTypes`, and `baggage`.

The option would not help readers of raw Pub/Sub messages, because they still would not get the large header. The receiver would still need to read overflow, because of ServicePulse edits, endpoints with the other setting, and messages in flight. The option adds a second sending behavior to test and document, and a developer can turn it off without knowing the effect on the error queue. Rejected. Logging or counting overflow, and documenting the format for consumers outside NServiceBus, address the concern without a setting.

### Write NServiceBus headers to attributes first

Writing NServiceBus headers before custom headers would mean that only custom headers overflow when the attribute count runs out. This does not help with long values, which cause most overflow. Only readers of raw Pub/Sub messages would benefit, because every reader through the receiver gets all headers either way. Rejected.

### Split long values across several attributes

The dispatcher could split a long value, such as `EnclosedMessageTypes` on `;`, across numbered attributes, and the receiver could join them. Nothing would be lost. A stack trace has no length limit, so neither has the number of attributes it needs, and `Message` alone needs up to 16 attributes. A name over 256 bytes, such as a `Data.*` key, cannot be split. Consumers outside NServiceBus would need to join the parts, and no other Particular transport splits headers. Rejected.
