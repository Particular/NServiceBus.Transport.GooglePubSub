// Temporary, diagnostic only. See RegionLatencyProbe.csproj.
using System.Diagnostics;
using Google.Api.Gax.ResourceNames;
using Google.Cloud.PubSub.V1;

var projectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT")
    ?? throw new InvalidOperationException("GOOGLE_CLOUD_PROJECT not set");
var runPrefix = Environment.GetEnvironmentVariable("PUBSUB_TEST_PREFIX") ?? $"region-probe-{DateTimeOffset.UtcNow:yyyyMMddHHmmss}-";

string?[] endpointsToTry =
[
    null, // global
    "us-central1-pubsub.googleapis.com",
    "us-west4-pubsub.googleapis.com",
    "us-east4-pubsub.googleapis.com",
    "us-west2-pubsub.googleapis.com",
    "us-east1-pubsub.googleapis.com",
];

foreach (var endpoint in endpointsToTry)
{
    var label = endpoint ?? "global";
    var builder = new PublisherServiceApiClientBuilder();
    if (endpoint is not null)
    {
        builder.Endpoint = endpoint;
    }

    PublisherServiceApiClient client;
    try
    {
        client = await builder.BuildAsync();
    }
    catch (Exception ex)
    {
        Console.WriteLine($"{label}: client build failed - {ex.GetType().Name}: {ex.Message}");
        continue;
    }

    var times = new List<long>();
    for (var i = 0; i < 2; i++)
    {
        var topicId = $"{runPrefix}{label.Replace(".", "-")}-{i}-topic";
        var topicName = TopicName.FromProjectTopic(projectId, topicId);

        var sw = Stopwatch.StartNew();
        try
        {
            await client.CreateTopicAsync(topicName);
            sw.Stop();
            times.Add(sw.ElapsedMilliseconds);
        }
        catch (Exception ex)
        {
            sw.Stop();
            Console.WriteLine($"{label} attempt {i}: {sw.ElapsedMilliseconds} ms - threw {ex.GetType().Name}: {ex.Message}");
            continue;
        }

        try { await client.DeleteTopicAsync(topicName); } catch { /* best effort cleanup */ }
    }

    if (times.Count > 0)
    {
        Console.WriteLine($"{label}: [{string.Join(", ", times)}] ms  avg={times.Average():F0}ms");
    }
}
