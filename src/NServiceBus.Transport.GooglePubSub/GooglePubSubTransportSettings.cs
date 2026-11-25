namespace Transport.GooglePubSub;

using System;
using Google.Api.Gax;

sealed class GooglePubSubTransportSettings(GooglePubSubTransportOptions options, string projectId)
{
    public string ProjectId { get; } = projectId;
    public string? ResourceNamePrefix { get; } = options.ResourceNamePrefix;
    public long? PublishBatchMaxMessages { get; } = options.PublishBatchMaxMessages;
    public long? PublishBatchMaxBytes { get; } = options.PublishBatchMaxBytes;
    public TimeSpan? PublishBatchDelay { get; } = options.PublishBatchDelay;
    public bool ThrowOnMissingTopicWhenPublishing { get; } = options.ThrowOnMissingTopicWhenPublishing;
    public string? ServiceEndpoint { get; } = options.ServiceEndpoint;
    public EmulatorDetection EmulatorDetection { get; } = options.EmulatorDetection;
    public TimeSpan? MaxAutoLeaseRenewalDuration { get; } = options.MaxAutoLeaseRenewalDuration;
}