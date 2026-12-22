namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using NServiceBus.Transport;
using Encoding = System.Text.Encoding;

// See docs/message-headers.md for the overflow format.
static class PubSubMessageMapper
{
    public const string OverflowHeadersLengthAttribute = "NServiceBus.Transport.GooglePubSub.OverflowHeadersLength";

    // See docs/decisions/2026-11-18-unreadable-messages.md.
    public const string UnreadableOverflowHeadersLengthAttribute = "NServiceBus.Transport.GooglePubSub.UnreadableOverflowHeadersLength";

    // Pub/Sub has no native per-message expiry. See docs/decisions/2026-10-30-time-to-be-received.md.
    public const string TimeToBeReceivedAttribute = "NServiceBus.Transport.GooglePubSub.TimeToBeReceived";

    // See docs/message-headers.md#content-type-from-other-producers.
    public const string ContentTypeAttribute = "content-type";

    const int MaxAttributes = 100;
    const int MaxAttributeKeyBytes = 256;
    const int MaxAttributeValueBytes = 1024;

    public static PubsubMessage ToPubsubMessage(IOutgoingTransportOperation operation)
    {
        var message = operation.Message;

        if (message.Headers.ContainsKey(OverflowHeadersLengthAttribute))
        {
            throw new InvalidOperationException(
                $"The header '{OverflowHeadersLengthAttribute}' is reserved by the Google Pub/Sub transport. Remove it from message '{message.MessageId}'.");
        }

        if (message.Headers.ContainsKey(TimeToBeReceivedAttribute))
        {
            throw new InvalidOperationException(
                $"The header '{TimeToBeReceivedAttribute}' is reserved by the Google Pub/Sub transport. Remove it from message '{message.MessageId}'.");
        }

        var discardIfNotReceivedBefore = operation.Properties.DiscardIfNotReceivedBefore;
        TimeSpan? timeToBeReceived = discardIfNotReceivedBefore is not null && discardIfNotReceivedBefore.MaxTime < TimeSpan.MaxValue
            ? discardIfNotReceivedBefore.MaxTime
            : null;

        var pubSubMessage = new PubsubMessage();
        Dictionary<string, string>? overflowHeaders = null;
        string? lastAttributeKey = null;

        // The TimeToBeReceived attribute always needs a slot; the overflow-length attribute takes one only when a header overflows.
        var maxHeaderAttributes = MaxAttributes - (timeToBeReceived.HasValue ? 1 : 0);

        foreach (var header in message.Headers)
        {
            // Pub/Sub does not deliver empty attributes, and MapField throws for null. See docs/message-headers.md.
            if (string.IsNullOrEmpty(header.Value))
            {
                continue;
            }

            if (pubSubMessage.Attributes.Count < maxHeaderAttributes && FitsInAttribute(header.Key, header.Value))
            {
                pubSubMessage.Attributes[header.Key] = header.Value;
                lastAttributeKey = header.Key;
            }
            else
            {
                (overflowHeaders ??= [])[header.Key] = header.Value;
            }
        }

        if (overflowHeaders is null)
        {
            pubSubMessage.Data = ByteString.CopyFrom(message.Body.Span);
        }
        else
        {
            // The overflow length needs an attribute of its own. A full map always has a last key.
            if (pubSubMessage.Attributes.Count == maxHeaderAttributes && lastAttributeKey is { } lastKey)
            {
                overflowHeaders[lastKey] = pubSubMessage.Attributes[lastKey];
                pubSubMessage.Attributes.Remove(lastKey);
            }

            var headerBytes = JsonSerializer.SerializeToUtf8Bytes(overflowHeaders, OverflowHeadersJsonContext.Default.DictionaryStringString);
            var data = new byte[headerBytes.Length + message.Body.Length];
            headerBytes.CopyTo(data, 0);
            message.Body.Span.CopyTo(data.AsSpan(headerBytes.Length));

            pubSubMessage.Attributes[OverflowHeadersLengthAttribute] = headerBytes.Length.ToString(CultureInfo.InvariantCulture);
            pubSubMessage.Data = UnsafeByteOperations.UnsafeWrap(data);
        }

        if (timeToBeReceived is { } ttbr)
        {
            pubSubMessage.Attributes[TimeToBeReceivedAttribute] = ttbr.ToString("c", CultureInfo.InvariantCulture);
        }

        return pubSubMessage;
    }

    public static (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) FromPubsubMessage(PubsubMessage message)
    {
        var (headers, body) = ReadHeadersAndBody(message);

        // Runs after overflow is read, so that a value an NServiceBus sender wrote is never replaced.
        if (!headers.ContainsKey(Headers.ContentType) && headers.TryGetValue(ContentTypeAttribute, out var contentType))
        {
            headers[Headers.ContentType] = contentType;
        }

        return (headers, body);
    }

    static (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) ReadHeadersAndBody(PubsubMessage message)
    {
        var headers = new Dictionary<string, string>(message.Attributes);
        var data = message.Data.Memory;

        if (!headers.Remove(OverflowHeadersLengthAttribute, out var lengthValue))
        {
            return (headers, data);
        }

        var length = int.Parse(lengthValue, NumberStyles.None, CultureInfo.InvariantCulture);
        var overflowHeaders = JsonSerializer.Deserialize(data.Span[..length], OverflowHeadersJsonContext.Default.DictionaryStringString)
            ?? throw new JsonException("The overflow headers are the JSON literal null.");

        foreach (var header in overflowHeaders)
        {
            headers[header.Key] = header.Value;
        }

        return (headers, data[length..]);
    }

    static bool FitsInAttribute(string key, string value) =>
        FitsInUtf8Bytes(key, MaxAttributeKeyBytes) && FitsInUtf8Bytes(value, MaxAttributeValueBytes);

    // A UTF-16 code unit encodes to one to three UTF-8 bytes, so only lengths between the two bounds need a byte count.
    static bool FitsInUtf8Bytes(string value, int maxBytes) =>
        value.Length <= maxBytes / 3 || (value.Length <= maxBytes && Encoding.UTF8.GetByteCount(value) <= maxBytes);
}

[JsonSerializable(typeof(Dictionary<string, string>))]
partial class OverflowHeadersJsonContext : JsonSerializerContext;