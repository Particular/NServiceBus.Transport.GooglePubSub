# Message headers

The dispatcher writes each NServiceBus header as a Pub/Sub message attribute with the same name and value. The receiver reads the attributes back as headers, and adds `NServiceBus.ContentType` for a message from another producer that sets a `content-type` attribute (see [Content type from other producers](#content-type-from-other-producers)). A header that does not fit Pub/Sub's attribute limits travels in the message body instead.

## Headers that exceed attribute limits

Google Cloud Pub/Sub [limits attributes](https://cloud.google.com/pubsub/quotas) to 100 per message, 256 bytes per name, and 1024 bytes per value. Pub/Sub rejects a publish that exceeds a limit with `INVALID_ARGUMENT`. `PublisherClient` sends batched messages in one request, so the rejection also fails every other message in that batch. The Pub/Sub emulator does not enforce these limits.

NServiceBus sets headers that can exceed these limits:

- `NServiceBus.ExceptionInfo.StackTrace` holds the full exception text, without a length limit.
- `NServiceBus.ExceptionInfo.Message` holds up to 16,384 characters.
- `NServiceBus.ExceptionInfo.Data.*` adds one header for each entry in the exception's `Data` dictionary.
- `NServiceBus.EnclosedMessageTypes` lists assembly-qualified type names, and grows with each type a message implements.

The first three are set when a message moves to the error queue. If that send failed, the message would return to the queue and fail again indefinitely.

The dispatcher therefore writes only the headers that fit as attributes. A header fits when its name is at most 256 bytes and its value at most 1024 bytes, both in UTF-8, and an attribute is still free for it. Headers can use all 100 attributes, or 99 when the message has a `TimeToBeReceived` (see [TimeToBeReceived](#timetobereceived)). When any header does not fit, the dispatcher also moves the last header attribute, if all of them are in use, into the body, so that one attribute is free for the overflow length. The transport reserves the name `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength`, and the dispatcher throws for a message with a header of that name.

When a header does not fit, the dispatcher writes the message as follows:

- `Data` starts with the headers that do not fit, as a UTF-8 JSON object, followed by the body bytes.
- The attribute `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` holds the length of the JSON in bytes, as a decimal number.

When the receiver finds that attribute, it reads the JSON from the start of `Data`, adds those headers to the attributes, and uses the remaining bytes as the body. It does not return the `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` attribute as a header. Messages without overflow have no such attribute, and their `Data` is the body.

A consumer that reads the subscription without NServiceBus must apply the same rule when the attribute is present.

[Carry headers that exceed Pub/Sub attribute limits in the message body](decisions/2026-10-31-header-overflow.md) records why the transport uses this format.

The overflow JSON adds to the size of the message. Pub/Sub [limits a publish request](https://cloud.google.com/pubsub/quotas) to 10,000,000 bytes. The dispatcher does not check that limit, so a message whose body and overflow headers exceed it fails to publish.

## Content type from other producers

Core selects the deserializer from `NServiceBus.ContentType`, and the CloudEvents structured unwrapper in Strict mode recognizes a CloudEvent by it. Pub/Sub messages have no native content type property. A producer that does not use NServiceBus can set a `content-type` attribute instead, as the [Google Cloud Pub/Sub protocol binding for CloudEvents](https://github.com/googleapis/google-cloudevents/blob/main/docs/spec/pubsub.md) requires.

When a received message has a `content-type` attribute and no `NServiceBus.ContentType` header, the receiver sets `NServiceBus.ContentType` to the attribute's value. The receiver checks after it reads the headers that traveled in the body, so it never replaces a value that an NServiceBus sender wrote. Attribute names are case sensitive, and the receiver reads only `content-type`, the name the binding uses. The `content-type` header stays.

Recoverability gets the same headers as the pipeline, so a copy that moves to the error queue carries `NServiceBus.ContentType`.

## Headers with empty values are dropped

Google Cloud Pub/Sub accepts an attribute with an empty value on publish, but does not deliver it. The Pub/Sub emulator does deliver it. The dispatcher skips a header whose value is an empty string, so the header is missing on the receiving side in every case: against Pub/Sub or the emulator, and whether the other headers travel as attributes or in the body. The transport does not log the skipped header.

Code that checks for a header with `ContainsKey` and sets it to an empty string does not work with this transport. Give such marker headers a non-empty value.

## Headers with null values are not sent

The dispatcher skips a header whose value is null, because a Pub/Sub attribute cannot hold null. The header is missing on the receiving side, as it is for an empty value. Core's header dictionary is typed as non-nullable, but a pipeline behavior can still set a value to null.

## Unreadable overflow headers

When `NServiceBus.Transport.GooglePubSub.OverflowHeadersLength` is not a decimal number, the length exceeds the size of `Data`, or the JSON at the start of `Data` is not a JSON object, the receiver cannot read the message's headers. It moves the message to the error queue instead of delivering it, renaming the attribute to `NServiceBus.Transport.GooglePubSub.UnreadableOverflowHeadersLength` so that a retry of the copy does not try to read it again the same way. See [Move messages the receiver cannot read to the error queue](decisions/2026-11-18-unreadable-messages.md).

## TimeToBeReceived

The dispatcher writes `NServiceBus.Transport.GooglePubSub.TimeToBeReceived`, an attribute reserved for enforcing `TimeToBeReceived`, which Pub/Sub has no native equivalent for. It takes one of the 100 attributes, so headers on such a message can use only 99. The dispatcher throws for a message with a header of that name, the same as for the overflow-length attribute. The receiver removes it before any header reaches the pipeline. A consumer that reads the subscription without NServiceBus sees this attribute on a message that was sent with `TimeToBeReceived` and should ignore it. See [Enforce TimeToBeReceived against each message's own publish time](decisions/2026-10-30-time-to-be-received.md).
