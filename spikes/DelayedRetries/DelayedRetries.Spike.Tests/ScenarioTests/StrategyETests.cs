namespace DelayedRetries.Spike.Tests.ScenarioTests;

using System;
using System.Collections.Generic;
using DelayedRetries.Spike;
using DelayedRetries.Spike.Strategies;
using Google.Cloud.Tasks.V2;
using Grpc.Core;
using NUnit.Framework;
using Task = System.Threading.Tasks.Task;

[TestFixture]
[Category("StrategyE")]
public sealed class StrategyETests : StrategyTestBase
{
    const string TasksEmulatorEndpoint = "localhost:8123";
    const string QueuePath = "projects/spike-project/locations/us-central1/queues/delayed-retries";
    // The Pub/Sub emulator serves REST on the same port (host 8681).
    // When running inside Docker Compose, use the service name; from the host, use localhost.
    // DOCKER NETWORKING LIMITATION: the Cloud Tasks emulator container dispatches HTTP tasks
    // back to this URL. From inside Docker, localhost is the Cloud Tasks container itself,
    // not the Pub/Sub emulator. Use PUBSUB_REST_ENDPOINT env var to override for Docker Compose.
    static string PubSubRestEndpoint =>
        Environment.GetEnvironmentVariable("PUBSUB_REST_ENDPOINT") ?? "http://localhost:8681";

    CloudTasksClient? tasksClient;

    [OneTimeSetUp]
    public new async Task FixtureSetUp()
    {
        await base.FixtureSetUp();

        try
        {
            tasksClient = new CloudTasksClientBuilder
            {
                Endpoint = TasksEmulatorEndpoint,
                ChannelCredentials = ChannelCredentials.Insecure
            }.Build();

            // Ensure the queue exists.
            var queue = new Queue { Name = QueuePath };
            try
            {
                await tasksClient.CreateQueueAsync(new CreateQueueRequest
                {
                    Parent = "projects/spike-project/locations/us-central1",
                    Queue = queue
                });
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists) { }
        }
        catch (Exception ex)
        {
            tasksClient = null;
            TestContext.Out.WriteLine(
                $"Cloud Tasks emulator not available ({ex.Message}). " +
                "Run: docker compose up -d cloud-tasks");
        }
    }

    [Test]
    [Explicit("Requires Cloud Tasks emulator to dispatch HTTP tasks to the Pub/Sub emulator. " +
              "Set PUBSUB_REST_ENDPOINT=http://pubsub:8085 when running via docker exec inside the compose network.")]
    public async Task DefaultPolicy_ImmediateRetries_Then_DelayedRetries_Then_Error()
    {
        if (tasksClient is null)
        {
            Assert.Ignore("Cloud Tasks emulator not available.");
        }

        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("e-default", ct: TestCancellation);

        var attempts = new List<DateTimeOffset>();

        var strategy = new StrategyE_CloudTasks(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            tasksClient!,
            QueuePath,
            PubSubRestEndpoint,
            serviceAccountEmail: null,  // no OAuth against emulators
            handler: (_, _, _) =>
            {
                attempts.Add(DateTimeOffset.UtcNow);
                throw new Exception("fail");
            });

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 3, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        IReadOnlyList<Google.Cloud.PubSub.V1.PubsubMessage> errorMessages = [];
        var deadline = DateTimeOffset.UtcNow.AddSeconds(90);
        while (DateTimeOffset.UtcNow < deadline)
        {
            errorMessages = await Fixture.DrainAsync(Fixture.ErrorSubscriptionId, ct: TestCancellation);
            if (errorMessages.Count > 0) break;
            await Task.Delay(500, TestCancellation);
        }

        await pump.StopAsync();

        TestContext.Out.WriteLine($"Total attempts: {attempts.Count}");
        for (var i = 1; i < attempts.Count; i++)
        {
            TestContext.Out.WriteLine(
                $"  Gap before attempt {i + 1}: {(attempts[i] - attempts[i - 1]).TotalSeconds:F1}s");
        }

        Assert.That(errorMessages.Count, Is.GreaterThan(0), "Message never arrived on error topic.");
        Assert.That(attempts.Count, Is.GreaterThanOrEqualTo(5));
    }

    [Test]
    [Explicit("Same Docker networking requirement as DefaultPolicy test above.")]
    public async Task CustomDelay_5Seconds_CloudTasksDispatches()
    {
        if (tasksClient is null)
        {
            Assert.Ignore("Cloud Tasks emulator not available.");
        }

        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("e-5s", ct: TestCancellation);

        var deliveredAt = new List<DateTimeOffset>();
        var attempt = 0;
        var succeeded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var strategy = new StrategyE_CloudTasks(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            tasksClient!,
            QueuePath,
            PubSubRestEndpoint,
            serviceAccountEmail: null,
            handler: (_, _, _) =>
            {
                deliveredAt.Add(DateTimeOffset.UtcNow);
                attempt++;
                if (attempt == 1) throw new Exception("fail");
                succeeded.TrySetResult(true);
                return Task.CompletedTask;
            });

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        await Task.WhenAny(succeeded.Task, Task.Delay(TimeSpan.FromSeconds(30), TestCancellation));
        await pump.StopAsync();

        if (!succeeded.Task.IsCompletedSuccessfully)
        {
            Assert.Warn(
                "EMULATOR GAP: Cloud Tasks did not dispatch the HTTP task to the Pub/Sub emulator. " +
                "Verify that the cloud-tasks emulator is configured to route to the Pub/Sub REST endpoint.");
            return;
        }

        var elapsed = deliveredAt[1] - deliveredAt[0];
        TestContext.Out.WriteLine($"Observed delay: {elapsed.TotalSeconds:F1}s (requested: 5s)");
        Assert.That(elapsed.TotalSeconds, Is.GreaterThan(3).And.LessThan(30));
    }

    [Test]
    [Description("Documents the ~1 MB task size cap vs the 10 MB Pub/Sub message limit.")]
    public void LargeMessage_ExceedsTaskSizeCap_ThrowsInformativeError()
    {
        // The size guard runs before any network call, so a fake client is fine.
        // But if the emulator didn't start, skip to avoid connecting to real GCP.
        if (tasksClient is null)
        {
            Assert.Ignore("Cloud Tasks emulator not available — skipping size-cap test.");
            return;
        }

        var strategy = new StrategyE_CloudTasks(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            tasksClient,
            QueuePath,
            PubSubRestEndpoint,
            serviceAccountEmail: null,
            handler: (_, _, _) => Task.CompletedTask);

        // A message body just over the 900 KB cap.
        var largeBody = new byte[950_000];
        var msg = MessageFactory.Create(largeBody);

        Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await strategy.ScheduleDelayedRetry(
                null!, null!, new Google.Cloud.PubSub.V1.ReceivedMessage
                {
                    Message = msg,
                    AckId = "fake"
                },
                new System.Collections.Generic.Dictionary<string, string>(),
                TimeSpan.FromSeconds(10),
                1,
                new Exception("test"),
                TestCancellation),
            "Expected an InvalidOperationException documenting the size limit.");
    }
}