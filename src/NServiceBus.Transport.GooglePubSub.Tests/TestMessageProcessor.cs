namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Threading;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Logging;

/// <summary>
/// Builds a <see cref="MessageProcessor"/> with the dependencies the receiver always supplies,
/// defaulting the ones a test does not care about.
/// </summary>
static class TestMessageProcessor
{
    // The subscription IDs the tests deliver from. The receiver configures retention before it pumps a subscription.
    static readonly string[] SubscriptionIds = ["input", "subscription", "other-subscription"];

    public static MessageProcessor Create(string receiveAddress, OnMessage onMessage, OnError onError, Action<string, Exception, CancellationToken> criticalErrorAction, ILogger logger, ManualErrorQueueMove errorQueue, SubscriptionRetentionPolicy? retentionPolicy = null, SubscriptionDeadLetterPolicy? deadLetterPolicy = null, ServerClockOffset? serverClockOffset = null, TimeProvider? timeProvider = null) =>
        new(receiveAddress, onMessage, onError, criticalErrorAction, logger, errorQueue,
            serverClockOffset ?? new ServerClockOffset(timeProvider ?? TimeProvider.System),
            retentionPolicy ?? SevenDayRetention(errorQueue, logger),
            // Unconfigured, so no delivery is the last one.
            deadLetterPolicy ?? new SubscriptionDeadLetterPolicy(errorQueue, logger, null));

    // The retention the installer creates subscriptions with.
    static SubscriptionRetentionPolicy SevenDayRetention(ManualErrorQueueMove errorQueue, ILogger logger)
    {
        var policy = new SubscriptionRetentionPolicy(errorQueue, logger, TimeProvider.System);
        var subscription = new Subscription { MessageRetentionDuration = Duration.FromTimeSpan(TimeSpan.FromDays(7)) };
        foreach (var subscriptionId in SubscriptionIds)
        {
            policy.Configure(subscriptionId, subscription);
        }

        return policy;
    }
}