namespace Transport.GooglePubSub;

using System.Collections.Generic;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Maps NServiceBus headers to Pub/Sub message attributes and back.
/// </summary>
/// <remarks>
/// Pub/Sub accepts an attribute with an empty value but drops it on delivery. The names of headers
/// with empty values therefore travel in one reserved attribute, separated by newlines.
/// </remarks>
static class PubSubMessageHeaders
{
    public const string EmptyHeadersAttribute = "NServiceBus.Transport.GooglePubSub.EmptyHeaders";
    const char Separator = '\n';

    public static void Write(Dictionary<string, string> headers, PubsubMessage message)
    {
        List<string>? emptyHeaders = null;

        foreach (var header in headers)
        {
            if (header.Value is "")
            {
                (emptyHeaders ??= []).Add(header.Key);
                continue;
            }

            // Pub/Sub limits each attribute value to 1 KB. The transport does not yet handle larger headers.
            message.Attributes[header.Key] = header.Value;
        }

        if (emptyHeaders is not null)
        {
            message.Attributes[EmptyHeadersAttribute] = string.Join(Separator, emptyHeaders);
        }
    }

    public static Dictionary<string, string> Read(PubsubMessage message)
    {
        var headers = new Dictionary<string, string>(message.Attributes);

        if (headers.Remove(EmptyHeadersAttribute, out var emptyHeaders))
        {
            foreach (var name in emptyHeaders.Split(Separator))
            {
                headers.TryAdd(name, string.Empty);
            }
        }

        return headers;
    }
}