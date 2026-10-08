namespace DelayedRetries.Spike;

/// <summary>
/// Header names that mirror NServiceBus conventions so the spike's behaviour is directly
/// comparable with what NServiceBus.Core would produce for a real transport.
/// </summary>
public static class RetryHeaders
{
    /// <summary>Integer: number of delayed retry deliveries performed so far.</summary>
    public const string DelayedRetries = "NServiceBus.Retries";

    /// <summary>ISO-8601 timestamp: when the first delayed retry was scheduled.</summary>
    public const string DelayedRetriesTimestamp = "NServiceBus.Retries.Timestamp";

    /// <summary>Integer: number of immediate retry attempts performed so far.</summary>
    public const string ImmediateRetries = "NServiceBus.ImmediateRetries";

    /// <summary>ISO-8601 timestamp: when the message was originally published.</summary>
    public const string OriginalPublishTime = "NServiceBus.OriginalPublishTime";
}