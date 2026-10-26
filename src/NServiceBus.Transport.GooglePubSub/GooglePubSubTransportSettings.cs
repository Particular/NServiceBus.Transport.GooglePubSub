namespace Transport.GooglePubSub;

using System;
using Google.Api.Gax;

sealed class GooglePubSubTransportSettings(GooglePubSubTransportOptions options, string projectId)
{
    public string ProjectId { get; } = projectId;
    public string? ResourceNamePrefix { get; } = options.ResourceNamePrefix;
    public long? MaxOutstandingMessages { get; } = options.MaxOutstandingMessages;
    public long? MaxOutstandingBytes { get; } = options.MaxOutstandingBytes;
    public TimeSpan? PublishDelay { get; } = options.PublishDelay;
    public bool ThrowOnMissingTopicWhenPublishing { get; } = options.ThrowOnMissingTopicWhenPublishing;
    public string? ServiceEndpoint { get; } = options.ServiceEndpoint;
    public EmulatorDetection EmulatorDetection { get; } = options.EmulatorDetection;
    public TimeSpan? MaxAutoLeaseRenewalDuration { get; } = options.MaxAutoLeaseRenewalDuration;
}