namespace Transport.GooglePubSub;

using System;

/// <summary>
/// Applies <see cref="GooglePubSubTransportOptions.ResourceNamePrefix"/> to a destination that did not
/// already go through <see cref="GooglePubSubTransportInfrastructure.ToTransportAddress"/>.
/// </summary>
/// <remarks>
/// NServiceBus core resolves most destinations through <c>ToTransportAddress</c>, which already applies
/// the prefix, but several places hand the transport an address core considers already physical, with no
/// further resolution: <c>SetDestination</c>, <c>OverridePublicReturnAddress</c>,
/// <c>ForwardCurrentMessageTo</c>, and the string overload of <c>AuditProcessedMessagesTo</c> on the
/// dispatch side, and <c>ReceiveSettings.ErrorQueue</c> plus <c>TransportDefinition.Initialize</c>'s
/// <c>sendingAddresses</c> on the installer side. Applying the prefix here too, idempotently, closes that
/// gap wherever it shows up.
/// </remarks>
static class ResourceNamePrefixer
{
    public static string Apply(string? prefix, string destination) =>
        string.IsNullOrEmpty(prefix) || destination.StartsWith(prefix, StringComparison.Ordinal)
            ? destination
            : prefix + destination;
}
