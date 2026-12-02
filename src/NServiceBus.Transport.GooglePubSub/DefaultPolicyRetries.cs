namespace NServiceBus.Transport.GooglePubSub;

using System;
using NServiceBus.Settings;

/// <summary>
/// The retries that core's default recoverability policy is configured with.
/// </summary>
sealed record DefaultPolicyRetries(int ImmediateRetries, int DelayedRetries)
{
    /// <summary>
    /// The delivery attempts a message that keeps failing uses before the default policy moves it to the error queue.
    /// </summary>
    public int DeliveryAttempts => (int)Math.Min(int.MaxValue, (1L + ImmediateRetries) * (1L + DelayedRetries));

    public static DefaultPolicyRetries FromSettings(IReadOnlySettings settings) =>
        new(settings.Get<int>(AckDeadlineDelayedRetryFeature.NumberOfImmediateRetriesKey),
            settings.Get<int>(AckDeadlineDelayedRetryFeature.NumberOfDelayedRetriesKey));
}