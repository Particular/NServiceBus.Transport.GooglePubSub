using System.Collections.Concurrent;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Follow-up to question 1: which ack deadline expirations increment delivery_attempt. Each variant
/// uses its own subscription and observes up to three deliveries.
/// </summary>
static class ExpiryExperiment
{
    static readonly ConcurrentQueue<string> Rows = new();
    static TimeSpan Wait = TimeSpan.FromMinutes(8);

    public static async Task Run(Infra infra)
    {
        if (Environment.GetEnvironmentVariable("SPIKE_EXPIRY_OPEN_ONLY") == "1")
        {
            Wait = TimeSpan.FromMinutes(20);
            await Task.WhenAll(
                Guard("stream deadline 10 s, stream open, no ModifyAckDeadline", "x-open10", infra, (r, d) => Task.CompletedTask, streamDeadline: 10),
                Guard("stream deadline 60 s, stream open, no ModifyAckDeadline", "x-open60", infra, (r, d) => Task.CompletedTask, streamDeadline: 60));
            Print();
            return;
        }

        await Task.WhenAll(
            Guard("stream deadline 10 s, stream open, no ModifyAckDeadline", "x-open10", infra, (r, d) => Task.CompletedTask, streamDeadline: 10),
            Guard("stream deadline 60 s, stream open, no ModifyAckDeadline", "x-open60", infra, (r, d) => Task.CompletedTask, streamDeadline: 60),
            Guard("ModifyAckDeadline 15 s on receipt, stream open", "x-mad15", infra, (r, d) => r.ModifyAckDeadline(d.AckId, 15), streamDeadline: 10),
            Guard("ModifyAckDeadline 60 s on receipt (pump renewal), stream open", "x-mad60", infra, (r, d) => r.ModifyAckDeadline(d.AckId, 60), streamDeadline: 60),
            Guard("ModifyAckDeadline 15 s on receipt, then stream closed and reopened after 30 s", "x-madclose", infra, async (r, d) =>
            {
                await r.ModifyAckDeadline(d.AckId, 15);
                await r.Close();
                await Task.Delay(30_000);
                r.Open();
            }, streamDeadline: 10),
            Guard("no ModifyAckDeadline, stream closed and reopened at once", "x-close", infra, async (r, d) =>
            {
                await r.Close();
                r.Open();
            }, streamDeadline: 10),
            UnaryPull(infra));
        Print();
    }

    static void Print()
    {
        Console.WriteLine("| Variant | Delivery | delivery_attempt | Seconds after previous delivery |");
        Console.WriteLine("|---|---:|---:|---:|");
        foreach (var row in Rows.Order(StringComparer.Ordinal))
        {
            Console.WriteLine(row);
        }
    }

    static async Task Guard(string variant, string suffix, Infra infra, Func<StreamReceiver, Delivery, Task> onDelivery, int streamDeadline)
    {
        try
        {
            var setup = await infra.CreateWithDeadLetter(suffix, ackDeadlineSeconds: 10);
            var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, streamAckDeadlineSeconds: streamDeadline);
            receiver.Open(reconnect: true);
            await infra.Publish(setup.Topic, variant);
            var published = DateTimeOffset.UtcNow;
            var previous = published;
            for (var n = 1; n <= 3; n++)
            {
                var d = await receiver.Next(Wait);
                if (d is null)
                {
                    Rows.Enqueue($"| {variant} | {n} | - | none within {Wait.TotalMinutes} min |");
                    break;
                }

                Rows.Enqueue($"| {variant} | {n} | {d.Attempt} | {(d.ReceivedAt - previous).TotalSeconds:F1} (stream {d.StreamNumber}, {(d.ReceivedAt - published).TotalSeconds:F1} s after publish) |");
                previous = d.ReceivedAt;
                if (n == 3)
                {
                    await receiver.Ack(d.AckId);
                }
                else
                {
                    await onDelivery(receiver, d);
                }
            }

            await receiver.Close();
            foreach (var end in receiver.StreamEnds)
            {
                Rows.Enqueue($"| {variant} | stream {end.Stream} ended | {end.How} | {(end.At - published).TotalSeconds:F1} s after publish |");
            }
        }
        catch (Exception ex)
        {
            Rows.Enqueue($"| {variant} | - | - | FAILED {ex.Message} |");
        }
    }

    // Baseline with unary Pull and the subscription's 10 s ack deadline.
    static async Task UnaryPull(Infra infra)
    {
        const string variant = "unary Pull, subscription deadline 10 s, no ModifyAckDeadline";
        var setup = await infra.CreateWithDeadLetter("x-unary", ackDeadlineSeconds: 10);
        await infra.Publish(setup.Topic, variant);
        var previous = DateTimeOffset.UtcNow;
        var n = 0;
        while (n < 3 && DateTimeOffset.UtcNow - previous < Wait)
        {
            var response = await infra.Subscriber.PullAsync(new PullRequest { SubscriptionAsSubscriptionName = setup.Subscription, MaxMessages = 10 });
            foreach (var m in response.ReceivedMessages)
            {
                n++;
                var now = DateTimeOffset.UtcNow;
                Rows.Enqueue($"| {variant} | {n} | {m.DeliveryAttempt} | {(now - previous).TotalSeconds:F1} |");
                previous = now;
                if (n == 3)
                {
                    await infra.Subscriber.AcknowledgeAsync(setup.Subscription, [m.AckId]);
                }
            }

            await Task.Delay(500);
        }
    }
}