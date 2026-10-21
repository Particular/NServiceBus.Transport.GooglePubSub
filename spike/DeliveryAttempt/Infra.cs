using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Api.Gax.ResourceNames;
using Google.Cloud.Iam.V1;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;

/// <summary>
/// Clients and resource helpers. Every resource name starts with <see cref="Prefix"/> so that the
/// cleanup command can find and delete it.
/// </summary>
sealed class Infra
{
    public const string Prefix = "spike-da-";

    public Infra(string projectId, string runId)
    {
        ProjectId = projectId;
        RunId = runId;
        IsEmulator = !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST"));
        Publisher = new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.Build();
        Subscriber = new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.Build();
    }

    public string ProjectId { get; }
    public string RunId { get; }
    public bool IsEmulator { get; }
    public PublisherServiceApiClient Publisher { get; }
    public SubscriberServiceApiClient Subscriber { get; }

    // The Pub/Sub service agent. The project number is read from the environment and never written to output.
    public static string ServiceAgent =>
        $"serviceAccount:service-{Environment.GetEnvironmentVariable("SPIKE_PROJECT_NUMBER") ?? throw new InvalidOperationException("Set SPIKE_PROJECT_NUMBER.")}@gcp-sa-pubsub.iam.gserviceaccount.com";

    public string Name(string suffix) => $"{Prefix}{RunId}-{suffix}";

    public TopicName Topic(string suffix) => TopicName.FromProjectTopic(ProjectId, Name(suffix));

    public SubscriptionName Sub(string suffix) => SubscriptionName.FromProjectSubscription(ProjectId, Name(suffix));

    public async Task<TopicName> CreateTopic(string suffix)
    {
        var topic = Topic(suffix);
        await Publisher.CreateTopicAsync(topic);
        return topic;
    }

    /// <summary>
    /// Creates a subscription like PubSubInstaller does, optionally with a dead-letter policy.
    /// </summary>
    public async Task<SubscriptionName> CreateSubscription(string suffix, TopicName topic, TopicName? deadLetterTopic = null, int? maxDeliveryAttempts = null, int ackDeadlineSeconds = 30, TimeSpan? retention = null)
    {
        var name = Sub(suffix);
        var subscription = new Subscription
        {
            SubscriptionName = name,
            TopicAsTopicName = topic,
            AckDeadlineSeconds = ackDeadlineSeconds,
            ExpirationPolicy = new ExpirationPolicy(),
            MessageRetentionDuration = Duration.FromTimeSpan(retention ?? TimeSpan.FromDays(7))
        };

        if (deadLetterTopic is not null)
        {
            subscription.DeadLetterPolicy = new DeadLetterPolicy { DeadLetterTopic = deadLetterTopic.ToString() };
            if (maxDeliveryAttempts is { } max)
            {
                subscription.DeadLetterPolicy.MaxDeliveryAttempts = max;
            }
        }

        await Subscriber.CreateSubscriptionAsync(subscription);
        return name;
    }

    /// <summary>
    /// Creates a source topic and subscription with a dead-letter topic, a subscription on the
    /// dead-letter topic, and the service agent's roles, as an installer would.
    /// </summary>
    public async Task<DeadLetterSetup> CreateWithDeadLetter(string suffix, int? maxDeliveryAttempts = 100, bool grantRoles = true, int ackDeadlineSeconds = 30, TimeSpan? retention = null)
    {
        var topic = await CreateTopic(suffix);
        var dlt = await CreateTopic(suffix + "-dlt");
        var dltSub = await CreateSubscription(suffix + "-dlt", dlt);
        var sub = await CreateSubscription(suffix, topic, dlt, maxDeliveryAttempts, ackDeadlineSeconds, retention);

        if (grantRoles && !IsEmulator)
        {
            await GrantDeadLetterRoles(dlt, sub);
        }

        return new DeadLetterSetup(topic, sub, dlt, dltSub);
    }

    public async Task GrantDeadLetterRoles(TopicName deadLetterTopic, SubscriptionName source)
    {
        await AddBinding(Publisher.IAMPolicyClient, deadLetterTopic.ToString(), "roles/pubsub.publisher");
        await AddBinding(Subscriber.IAMPolicyClient, source.ToString(), "roles/pubsub.subscriber");
    }

    static async Task AddBinding(IAMPolicyClient iam, string resource, string role)
    {
        var policy = await iam.GetIamPolicyAsync(new GetIamPolicyRequest { Resource = resource });
        policy.Bindings.Add(new Binding { Role = role, Members = { ServiceAgent } });
        await iam.SetIamPolicyAsync(new SetIamPolicyRequest { Resource = resource, Policy = policy });
    }

    public async Task<string> Publish(TopicName topic, string body, IDictionary<string, string>? attributes = null)
    {
        var message = new PubsubMessage { Data = ByteString.CopyFromUtf8(body) };
        if (attributes is not null)
        {
            message.Attributes.Add(attributes);
        }

        var response = await Publisher.PublishAsync(topic, [message]);
        return response.MessageIds[0];
    }

    public async Task<List<string>> PublishMany(TopicName topic, int count, Func<int, IDictionary<string, string>>? attributes = null)
    {
        var ids = new List<string>();
        foreach (var batch in Enumerable.Range(0, count).Chunk(500))
        {
            var messages = batch.Select(i =>
            {
                var m = new PubsubMessage { Data = ByteString.CopyFromUtf8($"message {i}") };
                if (attributes is not null)
                {
                    m.Attributes.Add(attributes(i));
                }

                return m;
            });
            var response = await Publisher.PublishAsync(topic, messages);
            ids.AddRange(response.MessageIds);
        }

        return ids;
    }

    /// <summary>
    /// Pulls with unary Pull until no message arrives for <paramref name="quiet"/>. Used to inspect dead-letter subscriptions.
    /// </summary>
    public async Task<List<ReceivedMessage>> Drain(SubscriptionName subscription, TimeSpan quiet, bool acknowledge = true)
    {
        var all = new List<ReceivedMessage>();
        var lastMessage = DateTime.UtcNow;
        while (DateTime.UtcNow - lastMessage < quiet)
        {
            PullResponse response;
            try
            {
                response = await Subscriber.PullAsync(new PullRequest { SubscriptionAsSubscriptionName = subscription, MaxMessages = 1000 }, CallSettings.FromExpiration(Expiration.FromTimeout(TimeSpan.FromSeconds(10))));
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded)
            {
                continue;
            }

            if (response.ReceivedMessages.Count == 0)
            {
                await Task.Delay(500);
                continue;
            }

            lastMessage = DateTime.UtcNow;
            all.AddRange(response.ReceivedMessages);
            if (acknowledge)
            {
                await Subscriber.AcknowledgeAsync(subscription, response.ReceivedMessages.Select(m => m.AckId));
            }
        }

        return all;
    }

    /// <summary>
    /// Deletes every topic and subscription whose name starts with the prefix. IAM bindings on a
    /// resource are deleted with it.
    /// </summary>
    public async Task<(List<string> Subscriptions, List<string> Topics)> DeleteAll(string prefix)
    {
        var subs = new List<string>();
        await foreach (var s in Subscriber.ListSubscriptionsAsync(ProjectName.FromProject(ProjectId)))
        {
            if (s.SubscriptionName.SubscriptionId.StartsWith(prefix, StringComparison.Ordinal))
            {
                await Subscriber.DeleteSubscriptionAsync(s.SubscriptionName);
                subs.Add(s.SubscriptionName.SubscriptionId);
            }
        }

        var topics = new List<string>();
        await foreach (var t in Publisher.ListTopicsAsync(ProjectName.FromProject(ProjectId)))
        {
            if (t.TopicName.TopicId.StartsWith(prefix, StringComparison.Ordinal))
            {
                await Publisher.DeleteTopicAsync(t.TopicName);
                topics.Add(t.TopicName.TopicId);
            }
        }

        return (subs, topics);
    }
}

sealed record DeadLetterSetup(TopicName Topic, SubscriptionName Subscription, TopicName DeadLetterTopic, SubscriptionName DeadLetterSubscription);