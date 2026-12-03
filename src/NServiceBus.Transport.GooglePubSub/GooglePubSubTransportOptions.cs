namespace NServiceBus;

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
    /// Prepended to every queue, topic, and subscription name the transport generates by default,
    /// including default event topics. Lets multiple logically separate deployments - environments,
    /// test runs, tenants - share a single Pub/Sub project without their resource names colliding.
    /// <c>null</c> (the default) adds no prefix.
    /// </summary>
    /// <remarks>
    /// Applies to every queue address except a topic ID passed explicitly to
    /// <see cref="PubSubEventTopology.PublishTo{TEvent}"/>/<see cref="PubSubEventTopology.SubscribeTo{TEvent}"/>
    /// is used exactly as given. The prefix must itself start with a letter to keep the combined
    /// name valid; see <c>docs/topology.md</c> for Pub/Sub's naming rules.
    /// </remarks>
    public string? ResourceNamePrefix { get; set; }

    /// <summary>
    /// Maximum number of messages accumulated before a Pub/Sub Publish RPC is sent. <c>null</c>
    /// uses the client default (100 messages). Raising the value increases throughput at the cost
    /// of higher per-message latency.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">For values less than 1 or greater than 1,000.</exception>
    public long? PublishBatchMaxMessages
    {
        get;
        set
        {
            if (value is { } count)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(count, 1, nameof(PublishBatchMaxMessages));
                ArgumentOutOfRangeException.ThrowIfGreaterThan(count, 1_000, nameof(PublishBatchMaxMessages));
            }

            field = value;
        }
    }

    /// <summary>
    /// Maximum total byte size of messages accumulated before a Pub/Sub Publish RPC is sent.
    /// <c>null</c> uses the client default (1 MB).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">For values less than 1 or greater than 10,000,000.</exception>
    public long? PublishBatchMaxBytes
    {
        get;
        set
        {
            if (value is { } bytes)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(bytes, 1, nameof(PublishBatchMaxBytes));
                ArgumentOutOfRangeException.ThrowIfGreaterThan(bytes, 10_000_000, nameof(PublishBatchMaxBytes));
            }

            field = value;
        }
    }

    /// <summary>
    /// Maximum time to wait before flushing a partial publish batch. <c>null</c> uses the client
    /// default (10 ms). Lowering the value reduces per-message latency at the cost of throughput.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">For a time span that is not greater than <see cref="TimeSpan.Zero"/>.</exception>
    public TimeSpan? PublishBatchDelay
    {
        get;
        set
        {
            if (value is { } delay)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(delay, TimeSpan.Zero, nameof(PublishBatchDelay));
            }

            field = value;
        }
    }

    /// <summary>
    /// Overrides the Pub/Sub service endpoint. <c>null</c> (the default) uses the standard
    /// Google Cloud Pub/Sub endpoint. Set this when accessing Pub/Sub through VPC Service Controls
    /// or a regional endpoint.
    /// </summary>
    /// <remarks>
    /// The emulator does not use this property. With <see cref="EmulatorDetection.EmulatorOnly"/>, a value
    /// makes the transport throw an <see cref="InvalidOperationException"/> when it creates a Pub/Sub client.
    /// With <see cref="EmulatorDetection.EmulatorOrProduction"/>, the transport ignores the value while the
    /// <c>PUBSUB_EMULATOR_HOST</c> environment variable is set.
    /// </remarks>
    public string? ServiceEndpoint { get; set; }

    /// <summary>
    /// Controls whether the transport connects to Google Cloud Pub/Sub or to the Pub/Sub emulator. The
    /// <c>PUBSUB_EMULATOR_HOST</c> environment variable holds the address of the emulator. The default is
    /// <see cref="EmulatorDetection.ProductionOnly"/>.
    /// </summary>
    /// <remarks>
    /// <list type="bullet">
    /// <item><see cref="EmulatorDetection.ProductionOnly"/> connects to Google Cloud Pub/Sub. When
    /// <c>PUBSUB_EMULATOR_HOST</c> is set, the transport throws an <see cref="InvalidOperationException"/>
    /// when it creates a Pub/Sub client.</item>
    /// <item><see cref="EmulatorDetection.EmulatorOnly"/> connects to the emulator and logs the emulator
    /// host at the information level. The transport throws an <see cref="InvalidOperationException"/> when
    /// it creates a Pub/Sub client if <c>PUBSUB_EMULATOR_HOST</c> is not set, if <see cref="ServiceEndpoint"/>
    /// is set, or if a credential is registered in dependency injection.</item>
    /// <item><see cref="EmulatorDetection.EmulatorOrProduction"/> connects to the emulator when
    /// <c>PUBSUB_EMULATOR_HOST</c> is set, and to Google Cloud Pub/Sub otherwise. While the variable is set,
    /// the transport ignores <see cref="ServiceEndpoint"/> and registered credentials, and logs a warning at
    /// startup, because the variable alone then sends every call to an unauthenticated, unencrypted
    /// endpoint.</item>
    /// <item><see cref="EmulatorDetection.None"/> connects to Google Cloud Pub/Sub and ignores
    /// <c>PUBSUB_EMULATOR_HOST</c>.</item>
    /// </list>
    /// </remarks>
    public EmulatorDetection EmulatorDetection { get; set; } = EmulatorDetection.ProductionOnly;

    /// <summary>
    /// Maximum total duration the transport keeps extending a received message's ack deadline while
    /// a handler is still processing it, counted from the start of the handler. <c>null</c> (the default)
    /// uses 60 minutes. Set this higher than the endpoint's longest-running handler to avoid Pub/Sub
    /// redelivering a message while it is still being processed. <see cref="TimeSpan.Zero"/> disables
    /// lease renewal of running handlers. A message waiting for a concurrency slot is renewed until its
    /// handler starts.
    /// </summary>
    /// <remarks>
    /// Lease renewal is best effort: if a <c>ModifyAckDeadline</c> call fails, the lease is not
    /// extended, and Pub/Sub may redeliver the message once its current deadline expires.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">For time spans less than <see cref="TimeSpan.Zero"/>, or greater than 12 hours.</exception>
    public TimeSpan? MaxAutoLeaseRenewalDuration
    {
        get;
        set
        {
            if (value is { } duration)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.Zero, nameof(MaxAutoLeaseRenewalDuration));
                ArgumentOutOfRangeException.ThrowIfGreaterThan(duration, TimeSpan.FromHours(12), nameof(MaxAutoLeaseRenewalDuration));
            }

            field = value;
        }
    }

    /// <summary>
    /// How long a subscription's StreamingPull connection tolerates sustained trouble before the
    /// transport takes the drastic action for that kind of subscription. <c>null</c> (the default)
    /// uses two minutes. For the endpoint's queue, and for an event subscription failing for any
    /// other reason than having been deleted, that action is raising a critical error, which by
    /// default stops the endpoint. For an event subscription whose native subscription was deleted -
    /// for example by another instance's <c>Unsubscribe</c> call - it is instead the grace period
    /// before the pump stops itself and the receiver forgets it; see
    /// docs/decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">For time spans at or less than <see cref="TimeSpan.Zero"/>.</exception>
    public TimeSpan? TimeToWaitBeforeTriggeringCircuitBreaker
    {
        get;
        set
        {
            if (value is { } threshold)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(threshold, TimeSpan.Zero, nameof(TimeToWaitBeforeTriggeringCircuitBreaker));
            }

            field = value;
        }
    }
}