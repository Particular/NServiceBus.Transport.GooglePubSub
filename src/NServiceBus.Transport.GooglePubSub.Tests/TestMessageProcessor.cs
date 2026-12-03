namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Threading;
using Microsoft.Extensions.Logging;

/// <summary>
/// Builds a <see cref="MessageProcessor"/> with the dependencies the receiver always supplies,
/// defaulting the ones a test does not care about.
/// </summary>
static class TestMessageProcessor
{
    public static MessageProcessor Create(string receiveAddress, OnMessage onMessage, OnError onError, Action<string, Exception, CancellationToken> criticalErrorAction, ILogger logger, ManualErrorQueueMove errorQueue, SubscriptionRetentionPolicy? retentionPolicy = null, SubscriptionDeadLetterPolicy? deadLetterPolicy = null, ServerClockOffset? serverClockOffset = null, TimeProvider? timeProvider = null) =>
        new(receiveAddress, onMessage, onError, criticalErrorAction, logger, errorQueue,
            serverClockOffset ?? new ServerClockOffset(timeProvider ?? TimeProvider.System),
            retentionPolicy,
            deadLetterPolicy);
}