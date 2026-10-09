namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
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

    /// <summary>
    /// Controls how outgoing messages are batched into Pub/Sub Publish RPCs: how many messages, how
    /// many bytes, or how long to wait before flushing a partial batch. Null (the default) uses
    /// <see cref="Google.Cloud.PubSub.V1.PublisherClient.DefaultBatchingSettings"/> - currently 100
    /// messages / 1 MB / 10 ms, scoped per destination topic. Lowering the delay/count thresholds
    /// trades throughput for lower per-message latency; raising them does the opposite.
    /// </summary>
    public BatchingSettings? PublishBatchingSettings { get; set; }

    /// <summary>
    /// Overrides the default transport behavior on message publishing and rethrows the underlying
    /// exception if the destination topic doesn't exist, instead of logging a warning and skipping
    /// the publish. Only applies to publishing events - sending to a missing queue always throws.
    /// </summary>
    public bool ThrowOnMissingTopicWhenPublishing { get; set; }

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
    [
        TransportTransactionMode.None,
        TransportTransactionMode.ReceiveOnly
    ];
}
