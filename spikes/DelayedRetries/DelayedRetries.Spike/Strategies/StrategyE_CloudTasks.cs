namespace DelayedRetries.Spike.Strategies;

using System;
using System.Collections.Generic;
using System.Threading;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Cloud.Tasks.V2;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
// Alias to avoid clash with Google.Cloud.Tasks.V2.Task
using Task = System.Threading.Tasks.Task;
using CloudTask = Google.Cloud.Tasks.V2.Task;

/// <summary>
/// Strategy E: delay a retry by creating a Cloud Tasks HTTP task scheduled to call the
/// Pub/Sub REST endpoint (POST /v1/projects/{project}/topics/{topic}:publish) at the due time.
///
/// Trade-offs:
/// + Precise scheduled delivery up to 30 days ahead.
/// + No relay subscription or poller process to run.
/// + Headers updated on the copy before the task is enqueued.
/// - Cloud Tasks task size is ~1 MB; Pub/Sub messages can be 10 MB (gap documented below).
/// - In production, needs a service account with roles/pubsub.publisher + oauth_token in the task.
/// - Against the emulator: the aertje/cloud-tasks-emulator dispatches HTTP tasks but uses fake OAuth;
///   the Pub/Sub emulator accepts REST on the same port, so this round-trip does work locally.
/// - Cloud Tasks has no official emulator; community emulator fidelity is limited.
/// </summary>
public sealed class StrategyE_CloudTasks : IDelayedRetryStrategy
{
    /// <summary>
    /// Cloud Tasks HTTP task payload cap (~1 MB base64-encoded).
    /// Pub/Sub messages can be 10 MB, so messages over this size cannot use this strategy.
    /// </summary>
    const int MaxTaskBodyBytes = 900_000;

    readonly Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler;
    readonly string projectId;
    readonly string errorTopicId;
    readonly CloudTasksClient tasksClient;
    readonly string queuePath;       // projects/{project}/locations/{location}/queues/{queue}
    readonly string pubSubEndpoint;  // e.g. http://localhost:8681  (emulator) or https://pubsub.googleapis.com
    readonly string? serviceAccountEmail; // null = emulator (no real OAuth)

    public StrategyE_CloudTasks(
        string projectId,
        string errorTopicId,
        CloudTasksClient tasksClient,
        string queuePath,
        string pubSubEndpoint,
        string? serviceAccountEmail,
        Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler)
    {
        this.projectId = projectId;
        this.errorTopicId = errorTopicId;
        this.tasksClient = tasksClient;
        this.queuePath = queuePath;
        this.pubSubEndpoint = pubSubEndpoint.TrimEnd('/');
        this.serviceAccountEmail = serviceAccountEmail;
        this.handler = handler;
    }

    public Task HandleMessage(
        PubsubMessage message,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken) =>
        handler(message, headers, cancellationToken);

    public async Task ScheduleDelayedRetry(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        TimeSpan delay,
        int newDelayedRetryCount,
        Exception exception,
        CancellationToken cancellationToken)
    {
        var dueAt = DateTimeOffset.UtcNow.Add(delay);

        // Update retry headers on the copy.
        var updatedAttributes = new Dictionary<string, string>(received.Message.Attributes.Count + 2);
        foreach (var kv in received.Message.Attributes)
        {
            updatedAttributes[kv.Key] = kv.Value;
        }
        updatedAttributes[RetryHeaders.DelayedRetries] = newDelayedRetryCount.ToString();
        if (!updatedAttributes.ContainsKey(RetryHeaders.DelayedRetriesTimestamp))
        {
            updatedAttributes[RetryHeaders.DelayedRetriesTimestamp] = DateTimeOffset.UtcNow.ToString("O");
        }

        // Build the Pub/Sub REST publish body.
        var bodyBytes = received.Message.Data.ToByteArray();

        if (bodyBytes.Length > MaxTaskBodyBytes)
        {
            // Cannot fit in a Cloud Tasks task. Fall back or throw.
            throw new InvalidOperationException(
                $"[StrategyE] Message body ({bodyBytes.Length:N0} bytes) exceeds the Cloud Tasks " +
                $"payload cap ({MaxTaskBodyBytes:N0} bytes). Use Strategy B or D for large messages.");
        }

        var publishRequest = new
        {
            messages = new[]
            {
                new
                {
                    data = Convert.ToBase64String(bodyBytes),
                    attributes = updatedAttributes
                }
            }
        };

        var publishJson = System.Text.Json.JsonSerializer.Serialize(publishRequest);
        var publishBody = System.Text.Encoding.UTF8.GetBytes(publishJson);

        // The destination topic's REST endpoint.
        var topicId = subscriptionName.SubscriptionId; // input topic == subscription ID in this spike
        var url = $"{pubSubEndpoint}/v1/projects/{projectId}/topics/{topicId}:publish";

        var cloudTask = new CloudTask
        {
            HttpRequest = new HttpRequest
            {
                Url = url,
                HttpMethod = HttpMethod.Post,
                Body = ByteString.CopyFrom(publishBody),
                Headers = { ["Content-Type"] = "application/json" }
            },
            ScheduleTime = Timestamp.FromDateTimeOffset(dueAt)
        };

        if (serviceAccountEmail is not null)
        {
            // Production: use an OAuth token so Cloud Tasks can call the Pub/Sub API.
            cloudTask.HttpRequest.OauthToken = new OAuthToken
            {
                ServiceAccountEmail = serviceAccountEmail,
                Scope = "https://www.googleapis.com/auth/cloud-platform"
            };
        }

        var createRequest = new CreateTaskRequest
        {
            Parent = queuePath,
            Task = cloudTask
        };

        await tasksClient.CreateTaskAsync(createRequest, cancellationToken).ConfigureAwait(false);

        // Ack the original — Cloud Tasks is the durable record now.
        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);

        Console.WriteLine(
            $"[StrategyE] Delayed retry {newDelayedRetryCount} enqueued as Cloud Task, due at {dueAt:O}.");
    }

    public async Task MoveToError(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        Exception exception,
        CancellationToken cancellationToken)
    {
        var errorMsg = new PubsubMessage { Data = received.Message.Data };
        foreach (var kv in received.Message.Attributes)
        {
            errorMsg.Attributes[kv.Key] = kv.Value;
        }
        errorMsg.Attributes["NServiceBus.FailedQ"] = subscriptionName.SubscriptionId;

        var publisher = await new PublisherClientBuilder
        {
            TopicName = TopicName.FromProjectTopic(projectId, errorTopicId),
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        await publisher.PublishAsync(errorMsg).ConfigureAwait(false);
        await publisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);
    }
}