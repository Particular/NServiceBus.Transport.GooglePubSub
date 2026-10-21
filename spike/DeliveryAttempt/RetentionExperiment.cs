using Google.Protobuf.WellKnownTypes;

/// <summary>
/// Question 5: does a message whose retention expires get dead-lettered? Four subscriptions on one
/// topic share one dead-letter topic, with 10-minute retention and max_delivery_attempts = 5.
/// Takes about 13 minutes.
/// </summary>
static class RetentionExperiment
{
    static readonly TimeSpan Retention = TimeSpan.FromMinutes(10);

    public static async Task Run(Infra infra)
    {
        var topic = await infra.CreateTopic("ret");
        var dlt = await infra.CreateTopic("ret-dlt");
        var dltSub = await infra.CreateSubscription("ret-dlt", dlt);
        var neverPulled = await infra.CreateSubscription("ret-never", topic, dlt, 5, retention: Retention);
        var nackedTwice = await infra.CreateSubscription("ret-nack2", topic, dlt, 5, retention: Retention);
        var leaseHeld = await infra.CreateSubscription("ret-held", topic, dlt, 5, retention: Retention);
        var control = await infra.CreateSubscription("ret-control", topic, dlt, 5, retention: Retention);
        foreach (var sub in new[] { neverPulled, nackedTwice, leaseHeld, control })
        {
            await infra.GrantDeadLetterRoles(dlt, sub);
        }

        await infra.Publish(topic, "retention");
        var publishedAt = DateTimeOffset.UtcNow;
        Console.WriteLine($"Published at {publishedAt:O}");

        var nack = new StreamReceiver(infra.Subscriber, nackedTwice);
        nack.Open();
        for (var i = 0; i < 2; i++)
        {
            var d = await nack.Next(TimeSpan.FromSeconds(60)) ?? throw new TimeoutException();
            Console.WriteLine($"ret-nack2: delivery_attempt {d.Attempt}, nack");
            await nack.Nack(d.AckId);
        }

        // Stop receiving after the second nack; the stream may already hold the third delivery.
        await nack.Close();
        if (await nack.Next(TimeSpan.FromSeconds(2)) is { } buffered)
        {
            Console.WriteLine($"ret-nack2: delivery_attempt {buffered.Attempt} was already on the stream; left unacknowledged");
        }

        var controlReceiver = new StreamReceiver(infra.Subscriber, control);
        controlReceiver.Open();
        var controlTask = Task.Run(async () =>
        {
            while (await controlReceiver.Next(TimeSpan.FromSeconds(60)) is { } d)
            {
                Console.WriteLine($"ret-control: delivery_attempt {d.Attempt}, nack");
                await controlReceiver.Nack(d.AckId);
            }
        });

        var held = new StreamReceiver(infra.Subscriber, leaseHeld);
        held.Open();
        var heldDelivery = await held.Next(TimeSpan.FromSeconds(60)) ?? throw new TimeoutException();
        var renewalErrors = 0;
        while (DateTimeOffset.UtcNow - publishedAt < Retention + TimeSpan.FromMinutes(2))
        {
            try
            {
                await held.ModifyAckDeadline(heldDelivery.AckId, 60);
            }
            catch (Exception ex)
            {
                renewalErrors++;
                Console.WriteLine($"ret-held: renewal failed at age {(DateTimeOffset.UtcNow - publishedAt).TotalMinutes:F1} min: {ex.Message}");
            }

            await Task.Delay(TimeSpan.FromSeconds(20));
        }

        Console.WriteLine($"ret-held: lease renewed until age {(DateTimeOffset.UtcNow - publishedAt).TotalMinutes:F1} min, {renewalErrors} renewal errors; now released with a nack");
        await held.Nack(heldDelivery.AckId);
        await Task.Delay(TimeSpan.FromSeconds(30));
        await held.Close();
        if (await held.Next(TimeSpan.Zero) is { } redelivered)
        {
            Console.WriteLine($"ret-held: redelivered after the nack, delivery_attempt {redelivered.Attempt}");
        }

        await controlReceiver.Close();
        await controlTask;

        foreach (var sub in new[] { neverPulled, nackedTwice, leaseHeld })
        {
            var remaining = await infra.Drain(sub, TimeSpan.FromSeconds(15));
            Console.WriteLine($"{sub.SubscriptionId}: {remaining.Count} messages left at age {(DateTimeOffset.UtcNow - publishedAt).TotalMinutes:F1} min");
        }

        var forwarded = await infra.Drain(dltSub, TimeSpan.FromSeconds(20));
        Console.WriteLine($"Dead-letter subscription: {forwarded.Count} messages");
        foreach (var m in forwarded)
        {
            var source = m.Message.Attributes.GetValueOrDefault("CloudPubSubDeadLetterSourceSubscription") ?? "?";
            Console.WriteLine($"  from {source}, CloudPubSubDeadLetterSourceDeliveryCount {m.Message.Attributes.GetValueOrDefault("CloudPubSubDeadLetterSourceDeliveryCount")}, forwarded at age {(m.Message.PublishTime.ToDateTimeOffset() - publishedAt).TotalMinutes:F1} min");
        }
    }
}