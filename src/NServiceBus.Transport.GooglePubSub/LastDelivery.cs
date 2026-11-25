namespace Transport.GooglePubSub;

/// <summary>
/// Marks a delivery whose delivery attempt reached the subscription's <c>MaxDeliveryAttempts</c>, after which
/// Pub/Sub does not deliver the message again. See docs/decisions/2026-11-18-dead-letter-topic.md.
/// </summary>
/// <param name="SubscriptionId">The subscription the message was received from.</param>
/// <param name="MaxDeliveryAttempts">The subscription's <c>MaxDeliveryAttempts</c>.</param>
/// <param name="RequiredDeliveryAttempts">The delivery attempts core's default policy needs, or <c>null</c> without core settings.</param>
sealed record LastDelivery(string SubscriptionId, int MaxDeliveryAttempts, int? RequiredDeliveryAttempts);