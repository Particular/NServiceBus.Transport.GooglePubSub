namespace Transport.GooglePubSub;

using System;
using Google.Api.Gax;

/// <summary>
/// Bindable settings for the Google Pub/Sub transport.
/// </summary>
/// <remarks>
/// Configure these settings before passing them to <see cref="GooglePubSubTransport"/>.
/// The transport copies their values during construction; later changes do not affect it.
/// </remarks>
public sealed class GooglePubSubTransportOptions
{
    /// <summary>
    /// The Google Cloud project that contains the Pub/Sub topics and subscriptions. When <c>null</c>,
    /// the transport resolves the project ID at startup in this order:
    /// <list type="number">
    /// <item>The <c>GOOGLE_CLOUD_PROJECT</c> environment variable.</item>
    /// <item>The <c>GCLOUD_PROJECT</c> environment variable.</item>
    /// <item>The GCE, GKE, Cloud Run, or App Engine metadata server.</item>
    /// </list>
    /// The local Pub/Sub emulator accepts any non-empty value.
    /// </summary>
    public string? ProjectId { get; set; }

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
    /// Rethrows the underlying exception when an event destination does not exist.
    /// The default logs a warning and skips the publish. Sending to a missing queue always throws.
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
    public string? ServiceEndpoint { get; set; }

    /// <summary>
    /// Controls how the transport detects whether the Pub/Sub emulator is configured. The default
    /// is <see cref="EmulatorDetection.EmulatorOrProduction"/>, which checks
    /// <c>PUBSUB_EMULATOR_HOST</c> and connects to the emulator when it is set.
    /// </summary>
    public EmulatorDetection EmulatorDetection { get; set; } = EmulatorDetection.EmulatorOrProduction;
}