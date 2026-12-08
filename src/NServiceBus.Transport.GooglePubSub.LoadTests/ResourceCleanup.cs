namespace NServiceBus.Transport.GooglePubSub.LoadTests;

using Google.Api.Gax.ResourceNames;
using Google.Cloud.PubSub.V1;

static class ResourceCleanup
{
    public static async Task DeleteWithPrefix(string projectId, string prefix, CancellationToken cancellationToken = default)
    {
        var subscriber = await new SubscriberServiceApiClientBuilder().BuildAsync(cancellationToken).ConfigureAwait(false);
        var publisher = await new PublisherServiceApiClientBuilder().BuildAsync(cancellationToken).ConfigureAwait(false);
        var project = ProjectName.FromProject(projectId);
        var topicPrefix = $"projects/{projectId}/topics/{prefix}";
        var deleted = 0;

        await foreach (var subscription in subscriber.ListSubscriptionsAsync(project).WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            if (subscription.SubscriptionName.SubscriptionId.StartsWith(prefix, StringComparison.Ordinal) || subscription.Topic.StartsWith(topicPrefix, StringComparison.Ordinal))
            {
                await subscriber.DeleteSubscriptionAsync(subscription.SubscriptionName, cancellationToken).ConfigureAwait(false);
                deleted++;
            }
        }

        await foreach (var topic in publisher.ListTopicsAsync(project).WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            if (topic.TopicName.TopicId.StartsWith(prefix, StringComparison.Ordinal))
            {
                await publisher.DeleteTopicAsync(topic.TopicName, cancellationToken).ConfigureAwait(false);
                deleted++;
            }
        }

        Console.WriteLine($"Deleted {deleted} topics and subscriptions with prefix '{prefix}'.");
    }
}
