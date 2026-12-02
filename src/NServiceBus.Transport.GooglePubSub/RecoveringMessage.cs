namespace NServiceBus.Transport.GooglePubSub;

/// <summary>
/// Identifies the received message while its recoverability callback is running, so the dispatcher
/// can recognize a satellite delayed retry without accepting arbitrary delayed sends.
/// </summary>
sealed record RecoveringMessage(string ReceiveAddress, string MessageId, int NextDelayedRetryAttempt);