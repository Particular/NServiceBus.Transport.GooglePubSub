namespace NServiceBus.Transport.GooglePubSub;

/// <summary>
/// What the subscription pump does with a received message after processing it.
/// </summary>
readonly record struct ProcessingOutcome(ProcessingResult Result, int AckDeadlineSeconds)
{
    public static ProcessingOutcome Ack { get; } = new(ProcessingResult.Ack, 0);

    public static ProcessingOutcome Nack { get; } = new(ProcessingResult.ModifyAckDeadline, 0);

    public static ProcessingOutcome RedeliverAfter(int seconds) => new(ProcessingResult.ModifyAckDeadline, seconds);
}

enum ProcessingResult
{
    Ack,
    ModifyAckDeadline
}