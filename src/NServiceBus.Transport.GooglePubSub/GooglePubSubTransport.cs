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
    readonly GooglePubSubTransportOptions capturedOptions;

    /// <summary>
    /// Creates a new instance of the Google Pub/Sub transport.
    /// </summary>
    /// <param name="options">Settings to copy during construction. <c>null</c> uses the defaults.</param>
    /// <remarks>Later changes to <paramref name="options"/> do not affect this transport.</remarks>
    public GooglePubSubTransport(GooglePubSubTransportOptions? options = null)
        : base(
            defaultTransactionMode: TransportTransactionMode.ReceiveOnly,
            // Delayed retries only. Delayed sends and saga timeouts throw NotSupportedException.
            supportsDelayedDelivery: true,
            supportsPublishSubscribe: true,
            // Enforced by the receiver against each message's own publish time, not natively by Pub/Sub.
            // See docs/decisions/2026-10-30-time-to-be-received.md.
            supportsTTBR: true)
    {
        options ??= new GooglePubSubTransportOptions();
        capturedOptions = new GooglePubSubTransportOptions
        {
            ProjectId = options.ProjectId,
            ResourceNamePrefix = options.ResourceNamePrefix,
            PublishBatchMaxMessages = options.PublishBatchMaxMessages,
            PublishBatchMaxBytes = options.PublishBatchMaxBytes,
            PublishBatchDelay = options.PublishBatchDelay,
            ServiceEndpoint = options.ServiceEndpoint,
            EmulatorDetection = options.EmulatorDetection,
            MaxAutoLeaseRenewalDuration = options.MaxAutoLeaseRenewalDuration,
            TimeToWaitBeforeTriggeringCircuitBreaker = options.TimeToWaitBeforeTriggeringCircuitBreaker
        };

        EnableEndpointFeature<AckDeadlineDelayedRetryFeature>();
    }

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

        var settings = await CreateSettings(cancellationToken).ConfigureAwait(false);
        Topology.ResourceNamePrefix = settings.ResourceNamePrefix;
        var infrastructure = new GooglePubSubTransportInfrastructure(settings, Topology, hostSettings, receivers, sendingAddresses);
        await infrastructure.InstallAsync(cancellationToken).ConfigureAwait(false);
        return infrastructure;
    }

    /// <inheritdoc />
    public override IReadOnlyCollection<TransportTransactionMode> GetSupportedTransactionModes() =>
    [
        TransportTransactionMode.None,
        TransportTransactionMode.ReceiveOnly
    ];

    internal async Task<GooglePubSubTransportSettings> CreateSettings(CancellationToken cancellationToken = default) =>
        new(capturedOptions, await ResolveProjectIdAsync(capturedOptions.ProjectId, cancellationToken).ConfigureAwait(false));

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

        var platform = await Platform.InstanceAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        return platform.ProjectId
               ?? throw new Exception(
                   "The Google Cloud project ID could not be determined. " +
                   "Set GooglePubSubTransportOptions.ProjectId, the GOOGLE_CLOUD_PROJECT environment variable, " +
                   "or run on GCE, GKE, Cloud Run, or App Engine.");
    }
}