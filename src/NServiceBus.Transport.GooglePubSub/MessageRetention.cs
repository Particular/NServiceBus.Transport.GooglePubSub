namespace NServiceBus.Transport.GooglePubSub;

using System;

/// <summary>
/// The publish-time retention budget for one received message.
/// </summary>
sealed record MessageRetention(DateTimeOffset? ExpiresAt, TimeProvider TimeProvider)
{
    internal static readonly TimeSpan SafetyMargin = TimeSpan.FromSeconds(30);

    public bool CanDelay(TimeSpan delay) =>
        ExpiresAt is { } expiry && expiry - TimeProvider.GetUtcNow() > TimeSpan.FromSeconds(PendingDelayedRetry.ToAckDeadlineSeconds(delay)) + SafetyMargin;
}