namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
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
    public GooglePubSubTransport()
        : base(
            defaultTransactionMode: TransportTransactionMode.ReceiveOnly,
            supportsDelayedDelivery: false,
            supportsPublishSubscribe: true,
            supportsTTBR: false)
    {
    }

    /// <summary>
    /// The Google Cloud project that hosts the Pub/Sub topics and subscriptions. When <c>null</c>
    /// (the default), the project ID is resolved at startup in this order:
    /// <list type="number">
    /// <item>The <c>GOOGLE_CLOUD_PROJECT</c> environment variable.</item>
    /// <item>The <c>GCLOUD_PROJECT</c> environment variable.</item>
    /// <item>The GCE / GKE / Cloud Run instance metadata server.</item>
    /// </list>
    /// When talking to the local Pub/Sub emulator any non-empty value is accepted.
    /// </summary>
    public string? ProjectId { get; set; }

    /// <summary>
    /// Maps event types to Pub/Sub topics for publish/subscribe. Configure before the endpoint
    /// starts, e.g. <c>transport.Topology.PublishTo&lt;MyEvent&gt;("my-topic")</c>.
    /// </summary>
    public PubSubEventTopology Topology { get; } = new();

    /// <summary>
    /// Maximum number of messages accumulated before a Pub/Sub Publish RPC is sent. <c>null</c>
    /// uses the client default (100 messages). Raising the value increases throughput at the cost
    /// of higher per-message latency.
    /// </summary>
    public long? MaxOutstandingMessages { get; set; }

    /// <summary>
    /// Maximum total byte size of messages accumulated before a Pub/Sub Publish RPC is sent.
    /// <c>null</c> uses the client default (1 MB).
    /// </summary>
    public long? MaxOutstandingBytes { get; set; }

    /// <summary>
    /// Maximum time to wait before flushing a partial publish batch. <c>null</c> uses the client
    /// default (10 ms). Lowering the value reduces per-message latency at the cost of throughput.
    /// </summary>
    public TimeSpan? PublishDelay { get; set; }

    /// <summary>
    /// Overrides the default transport behavior on message publishing and rethrows the underlying
    /// exception if the destination topic doesn't exist, instead of logging a warning and skipping
    /// the publish. Only applies to publishing events - sending to a missing queue always throws.
    /// </summary>
    public bool ThrowOnMissingTopicWhenPublishing { get; set; }

    /// <summary>
    /// Overrides the Pub/Sub service endpoint. <c>null</c> (the default) uses the standard
    /// Google Cloud Pub/Sub endpoint. Set this when accessing Pub/Sub through VPC Service Controls
    /// or a regional endpoint.
    /// </summary>
    /// <remarks>
    /// <see cref="EmulatorDetection"/> takes precedence when the <c>PUBSUB_EMULATOR_HOST</c>
    /// environment variable is set, regardless of this property.
    /// </remarks>
    public string? Endpoint { get; set; }

    /// <summary>
    /// Controls how the transport detects whether the Pub/Sub emulator is configured. The default
    /// is <see cref="Google.Api.Gax.EmulatorDetection.EmulatorOrProduction"/>, which checks
    /// <c>PUBSUB_EMULATOR_HOST</c> and connects to the emulator when it is set.
    /// </summary>
    public EmulatorDetection EmulatorDetection { get; set; } = EmulatorDetection.EmulatorOrProduction;

    /// <summary>
    /// An optional callback to further configure the <see cref="PublisherServiceApiClientBuilder"/>
    /// used to build the admin client for creating and managing topics. Invoked after the transport's
    /// own settings (<see cref="Endpoint"/>, <see cref="EmulatorDetection"/>) are applied;
    /// settings in the callback take priority over the transport-level properties.
    /// </summary>
    public Action<PublisherServiceApiClientBuilder>? CustomizePublisherServiceApiClient { get; set; }

    /// <summary>
    /// An optional callback to further configure the <see cref="SubscriberServiceApiClientBuilder"/>
    /// used to build the admin client for creating and managing subscriptions. Invoked after the
    /// transport's own settings are applied; see <see cref="CustomizePublisherServiceApiClient"/>
    /// for precedence details.
    /// </summary>
    public Action<SubscriberServiceApiClientBuilder>? CustomizeSubscriberServiceApiClient { get; set; }

    /// <summary>
    /// An optional callback to further configure the <see cref="PublisherClientBuilder"/> used
    /// to build the high-throughput streaming publisher clients (one per destination topic).
    /// Invoked after the transport's own settings are applied; <see cref="PublisherClientBuilder.TopicName"/>
    /// is always set by the transport after this callback and cannot be overridden here.
    /// The publish batching properties (<see cref="MaxOutstandingMessages"/>, <see cref="MaxOutstandingBytes"/>,
    /// <see cref="PublishDelay"/>) are also applied after this callback.
    /// </summary>
    public Action<PublisherClientBuilder>? CustomizePublisherClient { get; set; }

    /// <summary>
    /// An optional callback to further configure the <see cref="SubscriberClientBuilder"/> used
    /// to build the streaming subscriber clients (one per active subscription).
    /// Invoked after the transport's own settings are applied; <see cref="SubscriberClientBuilder.SubscriptionName"/>
    /// is always set by the transport after this callback and cannot be overridden here.
    /// </summary>
    public Action<SubscriberClientBuilder>? CustomizeSubscriberClient { get; set; }

    /// <inheritdoc />
    public override async Task<TransportInfrastructure> Initialize(HostSettings hostSettings, ReceiveSettings[] receivers, string[] sendingAddresses, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(hostSettings);
        ArgumentNullException.ThrowIfNull(receivers);
        ArgumentNullException.ThrowIfNull(sendingAddresses);

        var projectId = await ResolveProjectIdAsync(ProjectId, cancellationToken).ConfigureAwait(false);
        var infrastructure = new GooglePubSubTransportInfrastructure(this, projectId, hostSettings, receivers, sendingAddresses);
        await infrastructure.InstallAsync(cancellationToken).ConfigureAwait(false);
        return infrastructure;
    }

    /// <inheritdoc />
    public override IReadOnlyCollection<TransportTransactionMode> GetSupportedTransactionModes() =>
    [
        TransportTransactionMode.None,
        TransportTransactionMode.ReceiveOnly
    ];

    static async Task<string> ResolveProjectIdAsync(string? configured, CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(configured))
        {
            return configured;
        }

        var fromEnv = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT")
                      ?? Environment.GetEnvironmentVariable("GCLOUD_PROJECT");
        if (!string.IsNullOrWhiteSpace(fromEnv))
        {
            return fromEnv;
        }

        var platform = await Platform.InstanceAsync().ConfigureAwait(false);
        return platform.ProjectId
               ?? throw new Exception(
                   "The Google Cloud project ID could not be determined. " +
                   "Set the projectId constructor argument, the GOOGLE_CLOUD_PROJECT environment variable, " +
                   "or run on GCE, GKE, Cloud Run, or App Engine.");
    }
}