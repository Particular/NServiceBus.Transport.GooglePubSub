namespace NServiceBus.Transport.GooglePubSub;

using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;

// One per destination. Work is recorded only when it succeeds, so a failed or canceled attempt is retried by the next caller.
sealed partial class DestinationPublisher(string topicId, GooglePubSubTransportSettings settings, PubSubClientFactory factory, ILogger logger)
{
    public PublisherClient? Client => Volatile.Read(ref client);

    public ValueTask<PublisherClient> GetClient(CancellationToken cancellationToken = default) =>
        Volatile.Read(ref client) is { } built ? new(built) : BuildClient(cancellationToken);

    // See docs/decisions/2026-11-20-publisher-creates-missing-event-topics.md.
    public ValueTask EnsureTopicExists(CancellationToken cancellationToken = default) =>
        Volatile.Read(ref topicExists) ? default : CreateTopicIfMissing(cancellationToken);

    async ValueTask<PublisherClient> BuildClient(CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (client is not null)
            {
                return client;
            }

            PubSubResourceName.Validate(topicId);
            var built = await factory.CreatePublisherClientAsync(TopicName.FromProjectTopic(settings.ProjectId, topicId), cancellationToken).ConfigureAwait(false);
            Volatile.Write(ref client, built);
            return built;
        }
        finally
        {
            gate.Release();
        }
    }

    async ValueTask CreateTopicIfMissing(CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (topicExists)
            {
                return;
            }

            var publisherAdmin = await factory.GetPublisherAdminAsync(cancellationToken).ConfigureAwait(false);
            if (await PubSubInstaller.EnsureTopicExists(publisherAdmin, settings.ProjectId, topicId, cancellationToken).ConfigureAwait(false))
            {
                LogTopicCreated(logger, topicId);
            }

            Volatile.Write(ref topicExists, true);
        }
        finally
        {
            gate.Release();
        }
    }

    [LoggerMessage(LogLevel.Information, "Created topic '{TopicId}' before publishing to it. Events published before a subscription exists are not delivered.")]
    static partial void LogTopicCreated(ILogger logger, string topicId);

    readonly SemaphoreSlim gate = new(1, 1);
    PublisherClient? client;

    // Never reset, so a topic deleted while the endpoint runs is not recreated.
    bool topicExists;
}