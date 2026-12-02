namespace NServiceBus.Transport.GooglePubSub;

using System;

// Idempotent because core passes some destinations already resolved. See docs/topology.md#resource-name-prefix.
static class ResourceNamePrefixer
{
    public static string Apply(string? prefix, string destination) =>
        string.IsNullOrEmpty(prefix) || destination.StartsWith(prefix, StringComparison.Ordinal)
            ? destination
            : prefix + destination;
}