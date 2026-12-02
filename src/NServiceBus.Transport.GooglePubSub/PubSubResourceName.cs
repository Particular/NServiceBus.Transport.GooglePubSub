namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Text.RegularExpressions;

/// <summary>
/// Validates topic/subscription IDs against Pub/Sub's naming rules before they reach the API,
/// so a bad name (e.g. one derived from an endpoint named "GooglePubSub.Something") fails with a
/// clear message instead of a cryptic gRPC InvalidArgument.
/// See https://cloud.google.com/pubsub/docs/pubsub-basics#resource_names.
/// </summary>
static partial class PubSubResourceName
{
    [GeneratedRegex("^[A-Za-z][A-Za-z0-9\\-_.~+%]*$")]
    private static partial Regex ValidPattern();

    public static void Validate(string id)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);

        if (id.Length is < 3 or > 255)
        {
            throw new ArgumentException(
                $"'{id}' is {id.Length} characters long, but a Pub/Sub topic/subscription ID must be 3-255 " +
                "characters. Use a shorter name, e.g. via Topology.PublishTo/SubscribeTo. " +
                "See https://cloud.google.com/pubsub/docs/pubsub-basics#resource_names.");
        }

        if (!ValidPattern().IsMatch(id))
        {
            throw new ArgumentException(
                $"'{id}' is not a valid Pub/Sub topic/subscription ID. It must start with a letter and contain " +
                "only letters, numbers, dashes, underscores, periods, tildes, pluses or percent signs. " +
                "See https://cloud.google.com/pubsub/docs/pubsub-basics#resource_names.");
        }

        if (id.StartsWith("goog", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException(
                $"'{id}' is not a valid Pub/Sub topic/subscription ID: names starting with 'goog' are reserved by " +
                "Google. Rename the endpoint or queue so its address doesn't start with that (e.g. add a prefix) " +
                "and try again. See https://cloud.google.com/pubsub/docs/pubsub-basics#resource_names.");
        }
    }
}