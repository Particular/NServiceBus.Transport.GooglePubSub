namespace Transport.GooglePubSub;

using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using NServiceBus.Transport;

static class PubSubMessageMapper
{
    public static PubsubMessage ToPubsubMessage(OutgoingMessage message)
    {
        var pubSubMessage = new PubsubMessage
        {
            Data = ByteString.CopyFrom(message.Body.Span)
        };

        foreach (var header in message.Headers)
        {
            // MapField throws for a null value. See docs/message-headers.md.
            if (header.Value is null)
            {
                continue;
            }

            // Pub/Sub limits each attribute value to 1 KB. The transport does not yet handle larger headers.
            pubSubMessage.Attributes[header.Key] = header.Value;
        }

        return pubSubMessage;
    }
}
