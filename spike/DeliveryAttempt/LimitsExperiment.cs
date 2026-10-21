using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;

/// <summary>
/// Questions 4 and infrastructure 3: allowed values of max_delivery_attempts, what happens at the
/// limit, what happens without the service agent's roles, and adding a policy to an existing subscription.
/// </summary>
static class LimitsExperiment
{
    public static async Task Run(Infra infra)
    {
        await AllowedValues(infra);
        await Task.WhenAll(AtTheLimit(infra), WithoutRoles(infra), UpdateExisting(infra));
    }

    static async Task AllowedValues(Infra infra)
    {
        Console.WriteLine("## Allowed values of max_delivery_attempts");
        var topic = await infra.CreateTopic("values");
        var dlt = await infra.CreateTopic("values-dlt");
        foreach (var value in new int?[] { null, 0, 4, 5, 100, 101 })
        {
            var suffix = $"values-{value?.ToString() ?? "unset"}";
            try
            {
                var sub = await infra.CreateSubscription(suffix, topic, dlt, value);
                var read = await infra.Subscriber.GetSubscriptionAsync(sub);
                Console.WriteLine($"| {value?.ToString() ?? "unset"} | accepted | read back as {read.DeadLetterPolicy.MaxDeliveryAttempts} |");
            }
            catch (RpcException ex)
            {
                Console.WriteLine($"| {value?.ToString() ?? "unset"} | {ex.StatusCode} | {ex.Status.Detail} |");
            }
        }

        try
        {
            await infra.CreateSubscription("values-self", topic, topic, 5);
            Console.WriteLine("| dead-letter topic equal to the source topic | accepted | |");
        }
        catch (RpcException ex)
        {
            Console.WriteLine($"| dead-letter topic equal to the source topic | {ex.StatusCode} | {ex.Status.Detail} |");
        }
    }

    // With max_delivery_attempts = 5, complete every delivery with the same action and see when the message leaves.
    static async Task AtTheLimit(Infra infra)
    {
        var setup = await infra.CreateWithDeadLetter("limit", maxDeliveryAttempts: 5);
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, maxOutstanding: 20, streamAckDeadlineSeconds: 10);
        receiver.Open();
        var actions = new[] { "nack", "delay", "expire" };
        var ids = new Dictionary<string, string>();
        foreach (var action in actions)
        {
            for (var copy = 0; copy < 3; copy++)
            {
                ids[await infra.Publish(setup.Topic, action, new Dictionary<string, string> { ["action"] = action, ["probe"] = $"{action}-{copy}" })] = action;
            }
        }

        var attempts = ids.Keys.ToDictionary(id => id, _ => new List<int>());
        var probes = new Dictionary<string, string>();
        string ProbeOf(string id) => probes[id];
        var lastCompletion = new Dictionary<string, DateTimeOffset>();
        while (await receiver.Next(TimeSpan.FromSeconds(60)) is { } d)
        {
            attempts[d.MessageId].Add(d.Attempt);
            probes[d.MessageId] = d.Message.Message.Attributes["probe"];
            lastCompletion[d.MessageId] = DateTimeOffset.UtcNow;
            switch (ids[d.MessageId])
            {
                case "nack":
                    await receiver.Nack(d.AckId);
                    break;
                case "delay":
                    await receiver.ModifyAckDeadline(d.AckId, 5);
                    break;
            }
        }

        await receiver.Close();
        var forwarded = await infra.Drain(setup.DeadLetterSubscription, TimeSpan.FromSeconds(20));

        var lines = new List<string> { "## At the limit (max_delivery_attempts = 5)", "| Action | delivery_attempt values seen | Forwarded | CloudPubSubDeadLetterSourceDeliveryCount | Forwarded after last delivery |", "|---|---|---|---:|---:|" };
        foreach (var (id, action) in ids)
        {
            var match = forwarded.FirstOrDefault(m => m.Message.Attributes.GetValueOrDefault("probe") == ProbeOf(id));
            var count = match?.Message.Attributes.GetValueOrDefault("CloudPubSubDeadLetterSourceDeliveryCount") ?? "-";
            var after = match is null ? "-" : $"{(match.Message.PublishTime.ToDateTimeOffset() - lastCompletion[id]).TotalSeconds:F1} s";
            lines.Add($"| {action} | {string.Join(", ", attempts[id])} | {(match is null ? "no" : match.Message.MessageId == id ? "yes, same message ID" : "yes, new message ID")} | {count} | {after} |");
        }

        if (forwarded.Count > 0)
        {
            var sample = forwarded[0];
            lines.Add($"Forwarded attributes: {string.Join(", ", sample.Message.Attributes.Keys.Order())}; delivery_attempt on the dead-letter subscription: {sample.DeliveryAttempt}");
        }

        Console.WriteLine(string.Join(Environment.NewLine, lines));
    }


    // A dead-letter policy without the service agent's roles.
    static async Task WithoutRoles(Infra infra)
    {
        var setup = await infra.CreateWithDeadLetter("noroles", maxDeliveryAttempts: 5, grantRoles: false);
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription);
        receiver.Open();
        await infra.Publish(setup.Topic, "noroles");
        var attempts = new List<int>();
        while (attempts.Count < 10 && await receiver.Next(TimeSpan.FromSeconds(60)) is { } d)
        {
            attempts.Add(d.Attempt);
            if (attempts.Count == 10)
            {
                await receiver.Ack(d.AckId);
            }
            else
            {
                await receiver.Nack(d.AckId);
            }
        }

        await receiver.Close();
        var forwarded = await infra.Drain(setup.DeadLetterSubscription, TimeSpan.FromSeconds(15));
        Console.WriteLine($"## Without the service agent's roles (max_delivery_attempts = 5){Environment.NewLine}Nacked 9 times, then acknowledged. delivery_attempt values: {string.Join(", ", attempts)}. Forwarded: {forwarded.Count}.");
    }

    // Adding, removing, and re-adding a dead-letter policy on a subscription with a message in flight.
    static async Task UpdateExisting(Infra infra)
    {
        var topic = await infra.CreateTopic("update");
        var dlt = await infra.CreateTopic("update-dlt");
        await infra.CreateSubscription("update-dlt", dlt);
        var sub = await infra.CreateSubscription("update", topic);
        await infra.GrantDeadLetterRoles(dlt, sub);
        var receiver = new StreamReceiver(infra.Subscriber, sub);
        receiver.Open();
        await infra.Publish(topic, "update");

        var log = new List<string>();
        async Task Deliveries(string phase, int count)
        {
            for (var i = 0; i < count; i++)
            {
                var d = await receiver.Next(TimeSpan.FromSeconds(60)) ?? throw new TimeoutException(phase);
                log.Add($"| {phase} | {d.Attempt} |");
                await Task.Delay(1000);
                await receiver.Nack(d.AckId);
            }
        }

        async Task SetPolicy(DeadLetterPolicy? policy)
        {
            await infra.Subscriber.UpdateSubscriptionAsync(new UpdateSubscriptionRequest
            {
                Subscription = new Subscription { SubscriptionName = sub, DeadLetterPolicy = policy },
                UpdateMask = new FieldMask { Paths = { "dead_letter_policy" } }
            });
        }

        await Deliveries("no policy", 3);
        await SetPolicy(new DeadLetterPolicy { DeadLetterTopic = dlt.ToString(), MaxDeliveryAttempts = 100 });
        log.Add("| policy added (max 100) | |");
        await Deliveries("after adding", 6);
        await SetPolicy(null);
        log.Add("| policy removed | |");
        await Deliveries("after removing", 4);
        await SetPolicy(new DeadLetterPolicy { DeadLetterTopic = dlt.ToString(), MaxDeliveryAttempts = 100 });
        log.Add("| policy added again | |");
        await Deliveries("after adding again", 4);

        var last = await receiver.Next(TimeSpan.FromSeconds(60));
        if (last is not null)
        {
            await receiver.Ack(last.AckId);
        }

        await receiver.Close();
        Console.WriteLine($"## Updating an existing subscription{Environment.NewLine}| Phase | delivery_attempt |{Environment.NewLine}|---|---:|{Environment.NewLine}{string.Join(Environment.NewLine, log)}");
    }
}