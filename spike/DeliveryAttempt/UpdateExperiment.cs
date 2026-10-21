using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;

/// <summary>
/// Infrastructure question 3: when does delivery_attempt start counting after a dead-letter policy
/// is added to an existing subscription? Tracks a message published before the update and one
/// published after it, nacking both every 5 seconds for up to 6 minutes. With
/// SPIKE_RECONNECT_AFTER_UPDATE=1, the stream is reopened right after the update.
/// </summary>
static class UpdateExperiment
{
    static readonly int MaxDeliveryAttempts = int.Parse(Environment.GetEnvironmentVariable("SPIKE_UPDATE_MAX") ?? "100");
    static readonly TimeSpan Duration = TimeSpan.FromMinutes(int.Parse(Environment.GetEnvironmentVariable("SPIKE_UPDATE_MINUTES") ?? "6"));

    public static async Task Run(Infra infra)
    {
        var topic = await infra.CreateTopic("upd2");
        var dlt = await infra.CreateTopic("upd2-dlt");
        await infra.CreateSubscription("upd2-dlt", dlt);
        var sub = await infra.CreateSubscription("upd2", topic);
        await infra.GrantDeadLetterRoles(dlt, sub);
        var receiver = new StreamReceiver(infra.Subscriber, sub);
        receiver.Open();
        var before = await infra.Publish(topic, "before");
        var first = await receiver.Next(TimeSpan.FromSeconds(60)) ?? throw new TimeoutException();
        Console.WriteLine($"before update: delivery_attempt {first.Attempt}");
        await receiver.Nack(first.AckId);

        await infra.Subscriber.UpdateSubscriptionAsync(new UpdateSubscriptionRequest
        {
            Subscription = new Subscription { SubscriptionName = sub, DeadLetterPolicy = new DeadLetterPolicy { DeadLetterTopic = dlt.ToString(), MaxDeliveryAttempts = MaxDeliveryAttempts } },
            UpdateMask = new FieldMask { Paths = { "dead_letter_policy" } }
        });
        var updatedAt = DateTimeOffset.UtcNow;
        var read = await infra.Subscriber.GetSubscriptionAsync(sub);
        Console.WriteLine($"policy added; GetSubscription returns max_delivery_attempts {read.DeadLetterPolicy?.MaxDeliveryAttempts}");
        if (Environment.GetEnvironmentVariable("SPIKE_RECONNECT_AFTER_UPDATE") == "1")
        {
            // Deliveries already on the stream stay readable; nack them so they come back on the new stream.
            await receiver.Close();
            while (receiver.Reader.TryRead(out var buffered))
            {
                await receiver.Nack(buffered.AckId);
            }

            var gap = int.Parse(Environment.GetEnvironmentVariable("SPIKE_GAP_SECONDS") ?? "0");
            await Task.Delay(TimeSpan.FromSeconds(gap));
            receiver = new StreamReceiver(infra.Subscriber, sub);
            receiver.Open();
            Console.WriteLine($"new pump (new ClientId) started {gap} s after the update, with no stream connected in between");
        }

        var after = await infra.Publish(topic, "after");

        var seen = new Dictionary<string, string> { [before] = "published before", [after] = "published after" };
        var started = new HashSet<string>();
        while (DateTimeOffset.UtcNow - updatedAt < Duration && started.Count < 2)
        {
            var d = await receiver.Next(TimeSpan.FromSeconds(30));
            if (d is null)
            {
                continue;
            }

            Console.WriteLine($"{(d.ReceivedAt - updatedAt).TotalSeconds,6:F1} s after update, message {seen[d.MessageId]}: delivery_attempt {d.Attempt}");
            if (d.Attempt > 0 && started.Add(d.MessageId))
            {
                // Two more deliveries after the count starts show whether it continues from there.
                for (var i = 0; i < 2; i++)
                {
                    await receiver.Nack(d.AckId);
                    d = await receiver.Next(TimeSpan.FromSeconds(30)) ?? throw new TimeoutException();
                    Console.WriteLine($"{(d.ReceivedAt - updatedAt).TotalSeconds,6:F1} s after update, message {seen[d.MessageId]}: delivery_attempt {d.Attempt}");
                }

                await receiver.Ack(d.AckId);
                continue;
            }

            await Task.Delay(5000);
            await receiver.Nack(d.AckId);
        }

        await receiver.Close();
        var forwarded = await infra.Drain(infra.Sub("upd2-dlt"), TimeSpan.FromSeconds(15));
        Console.WriteLine($"Forwarded to the dead-letter topic: {forwarded.Count} ({string.Join(", ", forwarded.Select(m => m.Message.Data.ToStringUtf8() + " with CloudPubSubDeadLetterSourceDeliveryCount " + m.Message.Attributes.GetValueOrDefault("CloudPubSubDeadLetterSourceDeliveryCount")))})");
    }
}