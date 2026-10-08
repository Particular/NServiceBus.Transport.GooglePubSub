namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NServiceBus;
using NServiceBus.Transport;

/// <summary>
/// An NServiceBus transport backed by Google Cloud Pub/Sub.
/// </summary>
public class GooglePubSubTransport : TransportDefinition
{
    /// <summary>
    /// Creates a new instance of the Google Pub/Sub transport.
    /// </summary>
    /// <param name="projectId">
    /// The Google Cloud project that hosts the Pub/Sub topics and subscriptions. When talking to
    /// the local Pub/Sub emulator (via the PUBSUB_EMULATOR_HOST environment variable) any
    /// non-empty value is accepted.
    /// </param>
    public GooglePubSubTransport(string projectId)
        : base(
            defaultTransactionMode: TransportTransactionMode.ReceiveOnly,
            supportsDelayedDelivery: false,
            supportsPublishSubscribe: true,
            supportsTTBR: false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(projectId);

        ProjectId = projectId;
    }

    /// <summary>
    /// The Google Cloud project that hosts the Pub/Sub topics and subscriptions.
    /// </summary>
    public string ProjectId { get; }

    /// <summary>
    /// Maps event types to Pub/Sub topics for publish/subscribe. Configure before the endpoint
    /// starts, e.g. <c>transport.Topology.PublishTo&lt;MyEvent&gt;("my-topic")</c>.
    /// </summary>
    public PubSubEventTopology Topology { get; } = new();

    /// <inheritdoc />
    public override async Task<TransportInfrastructure> Initialize(HostSettings hostSettings, ReceiveSettings[] receivers, string[] sendingAddresses, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(hostSettings);
        ArgumentNullException.ThrowIfNull(receivers);
        ArgumentNullException.ThrowIfNull(sendingAddresses);

        var infrastructure = new GooglePubSubTransportInfrastructure(this, hostSettings, receivers, sendingAddresses);
        await infrastructure.InstallAsync(cancellationToken).ConfigureAwait(false);
        return infrastructure;
    }

    /// <inheritdoc />
    public override IReadOnlyCollection<TransportTransactionMode> GetSupportedTransactionModes() =>
        new[]
        {
            TransportTransactionMode.None,
            TransportTransactionMode.ReceiveOnly
        };
}
