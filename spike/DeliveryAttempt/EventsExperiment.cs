using System.Collections.Concurrent;
using System.Diagnostics;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Grpc.Core;

/// <summary>
/// Question 1 and 6: which events increment delivery_attempt with a StreamingPull receiver that
/// completes messages like the transport's pump. Each scenario uses its own subscription.
/// </summary>
static class EventsExperiment
{
    static readonly ConcurrentQueue<string> Rows = new();
    static readonly TimeSpan Wait = TimeSpan.FromSeconds(90);

    public static async Task Run(Infra infra)
    {
        var scenarios = new Func<Infra, Task>[]
        {
            NoDeadLetterPolicy, Nack, DelayedRetry, LeaseExpiry, ShutdownNack, StreamCloseWithoutCompletion, LeaseKeptAcrossReconnect, AcknowledgeFails, StaleAcknowledge
        };

        var watch = Stopwatch.StartNew();
        await Task.WhenAll(scenarios.Select(s => Guard(s, infra)));

        Console.WriteLine($"| Scenario | Step | Message | delivery_attempt | Note |");
        Console.WriteLine($"|---|---|---|---:|---|");
        foreach (var row in Rows.OrderBy(r => r, StringComparer.Ordinal))
        {
            Console.WriteLine(row);
        }

        Console.WriteLine($"Completed in {watch.Elapsed.TotalSeconds:F0} s. Emulator: {infra.IsEmulator}");
    }

    static async Task Guard(Func<Infra, Task> scenario, Infra infra)
    {
        try
        {
            await scenario(infra);
        }
        catch (Exception ex)
        {
            Record(scenario.Method.Name, 99, "-", -1, $"FAILED: {ex.GetType().Name}: {ex.Message}");
        }
    }

    static void Record(string scenario, int step, string messageId, int attempt, string note) =>
        Rows.Enqueue($"| {scenario} | {step:D2} | {Short(messageId)} | {attempt} | {note} |");

    static string Short(string messageId) => messageId.Length > 6 ? "…" + messageId[^6..] : messageId;

    static async Task<Delivery> Expect(StreamReceiver receiver, string scenario, TimeSpan? timeout = null)
    {
        var delivery = await receiver.Next(timeout ?? Wait);
        return delivery ?? throw new TimeoutException($"{scenario}: no delivery within {(timeout ?? Wait).TotalSeconds} s");
    }

    // Control: without a dead-letter policy the field is 0, and the raw response carries no googclient_deliveryattempt attribute.
    static async Task NoDeadLetterPolicy(Infra infra)
    {
        const string name = nameof(NoDeadLetterPolicy);
        var topic = await infra.CreateTopic("nodlp");
        var sub = await infra.CreateSubscription("nodlp", topic);
        var receiver = new StreamReceiver(infra.Subscriber, sub);
        receiver.Open();
        var id = await infra.Publish(topic, name);

        for (var step = 1; step <= 2; step++)
        {
            var d = await Expect(receiver, name);
            Record(name, step, d.MessageId, d.Attempt, $"attribute googclient_deliveryattempt present: {d.Message.Message.Attributes.ContainsKey("googclient_deliveryattempt")}; then nack");
            await receiver.Nack(d.AckId);
        }

        var last = await Expect(receiver, name);
        await receiver.Ack(last.AckId);
        await receiver.Close();
    }

    static async Task Nack(Infra infra)
    {
        const string name = nameof(Nack);
        var setup = await infra.CreateWithDeadLetter("nack");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription);
        receiver.Open();
        await infra.Publish(setup.Topic, name);

        var previous = DateTimeOffset.UtcNow;
        for (var step = 1; step <= 5; step++)
        {
            var d = await Expect(receiver, name);
            var note = step == 5 ? "ack" : "nack (ModifyAckDeadline 0)";
            Record(name, step, d.MessageId, d.Attempt, $"{note}; {(d.ReceivedAt - previous).TotalSeconds:F1} s after previous completion; googclient_deliveryattempt attribute: {d.Message.Message.Attributes.ContainsKey("googclient_deliveryattempt")}");
            previous = DateTimeOffset.UtcNow;
            if (step == 5)
            {
                await receiver.Ack(d.AckId);
            }
            else
            {
                await receiver.Nack(d.AckId);
            }
        }

        await receiver.Close();
    }

    static async Task DelayedRetry(Infra infra)
    {
        const string name = nameof(DelayedRetry);
        var setup = await infra.CreateWithDeadLetter("delay");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription);
        receiver.Open();
        await infra.Publish(setup.Topic, name);

        var previous = DateTimeOffset.UtcNow;
        for (var step = 1; step <= 4; step++)
        {
            var d = await Expect(receiver, name);
            Record(name, step, d.MessageId, d.Attempt, $"{(step == 4 ? "ack" : "ModifyAckDeadline 5 s")}; {(d.ReceivedAt - previous).TotalSeconds:F1} s after previous completion");
            previous = DateTimeOffset.UtcNow;
            if (step == 4)
            {
                await receiver.Ack(d.AckId);
            }
            else
            {
                await receiver.ModifyAckDeadline(d.AckId, 5);
            }
        }

        await receiver.Close();
    }

    // Renewals before expiry must not count; the expiry itself should.
    static async Task LeaseExpiry(Infra infra)
    {
        const string name = nameof(LeaseExpiry);
        var setup = await infra.CreateWithDeadLetter("expiry");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, streamAckDeadlineSeconds: 10);
        receiver.Open();
        await infra.Publish(setup.Topic, name);

        var d = await Expect(receiver, name);
        Record(name, 1, d.MessageId, d.Attempt, "received; renewed with ModifyAckDeadline 15 s four times, 5 s apart, then not renewed");
        for (var i = 0; i < 4; i++)
        {
            await receiver.ModifyAckDeadline(d.AckId, 15);
            await Task.Delay(5000);
        }

        var renewedUntil = DateTimeOffset.UtcNow.AddSeconds(10);
        d = await Expect(receiver, name);
        Record(name, 2, d.MessageId, d.Attempt, $"redelivered {(d.ReceivedAt - renewedUntil).TotalSeconds:F1} s after the last deadline; not renewed (stream deadline 10 s)");
        var deliveredAt = d.ReceivedAt;
        d = await Expect(receiver, name);
        Record(name, 3, d.MessageId, d.Attempt, $"redelivered {(d.ReceivedAt - deliveredAt).TotalSeconds:F1} s after previous delivery; ack");
        await receiver.Ack(d.AckId);
        await receiver.Close();
    }

    // The pump's Stop and ChangeConcurrency: cancel the stream, then nack messages that never started processing.
    static async Task ShutdownNack(Infra infra)
    {
        const string name = nameof(ShutdownNack);
        var setup = await infra.CreateWithDeadLetter("shutdown");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, maxOutstanding: 5);
        receiver.Open();
        await infra.PublishMany(setup.Topic, 5);

        var first = new List<Delivery>();
        while (first.Count < 5)
        {
            first.Add(await Expect(receiver, name));
        }

        await receiver.Close();
        foreach (var d in first)
        {
            Record(name, 1, d.MessageId, d.Attempt, "received, stream canceled, then nack");
            await receiver.Nack(d.AckId);
        }

        var next = new StreamReceiver(infra.Subscriber, setup.Subscription, maxOutstanding: 5);
        next.Open();
        for (var i = 0; i < 5; i++)
        {
            var d = await Expect(next, name);
            Record(name, 2, d.MessageId, d.Attempt, "received by a new pump (new ClientId); ack");
            await next.Ack(d.AckId);
        }

        await next.Close();
    }

    // A stream that closes without completing its messages, then reconnects with the same ClientId.
    static async Task StreamCloseWithoutCompletion(Infra infra)
    {
        const string name = nameof(StreamCloseWithoutCompletion);
        var setup = await infra.CreateWithDeadLetter("reconnect");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, maxOutstanding: 3);
        receiver.Open();
        await infra.PublishMany(setup.Topic, 3);

        var first = new List<Delivery>();
        while (first.Count < 3)
        {
            first.Add(await Expect(receiver, name));
        }

        await receiver.Close();
        var closedAt = DateTimeOffset.UtcNow;
        foreach (var d in first)
        {
            Record(name, 1, d.MessageId, d.Attempt, "received; stream canceled without completion or renewal (stream deadline 60 s)");
        }

        receiver.Open();
        for (var i = 0; i < 3; i++)
        {
            var d = await Expect(receiver, name, TimeSpan.FromSeconds(120));
            Record(name, 2, d.MessageId, d.Attempt, $"redelivered on the reconnected stream {(d.ReceivedAt - closedAt).TotalSeconds:F1} s after the close; ack");
            await receiver.Ack(d.AckId);
        }

        await receiver.Close();
    }

    // The pump renews leases with unary RPCs, independently of the stream. A reconnect alone should not count.
    static async Task LeaseKeptAcrossReconnect(Infra infra)
    {
        const string name = nameof(LeaseKeptAcrossReconnect);
        var setup = await infra.CreateWithDeadLetter("keptlease");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, streamAckDeadlineSeconds: 10);
        receiver.Open();
        await infra.Publish(setup.Topic, name);

        var d = await Expect(receiver, name);
        Record(name, 1, d.MessageId, d.Attempt, "received; stream closed and reopened 3 times over 60 s while the lease was renewed every 5 s");
        for (var i = 0; i < 12; i++)
        {
            await receiver.ModifyAckDeadline(d.AckId, 15);
            if (i % 4 == 0)
            {
                await receiver.Close();
                receiver.Open();
            }

            await Task.Delay(5000);
        }

        var duplicate = await receiver.Next(TimeSpan.Zero);
        Record(name, 2, duplicate?.MessageId ?? "-", duplicate?.Attempt ?? 0, duplicate is null ? "no redelivery while the lease was renewed; then nack" : "UNEXPECTED redelivery while the lease was renewed");
        await receiver.Nack(d.AckId);
        d = await Expect(receiver, name);
        Record(name, 3, d.MessageId, d.Attempt, "after the nack; ack");
        await receiver.Ack(d.AckId);
        await receiver.Close();
    }

    // An Acknowledge RPC that fails before it reaches the service: the lease then expires.
    static async Task AcknowledgeFails(Infra infra)
    {
        const string name = nameof(AcknowledgeFails);
        var setup = await infra.CreateWithDeadLetter("ackfail");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, streamAckDeadlineSeconds: 10);
        receiver.Open();
        await infra.Publish(setup.Topic, name);

        var d = await Expect(receiver, name);
        string outcome;
        try
        {
            await infra.Subscriber.AcknowledgeAsync(setup.Subscription, [d.AckId], CallSettings.FromExpiration(Expiration.FromDeadline(DateTime.UtcNow.AddSeconds(-1))));
            outcome = "Acknowledge succeeded";
        }
        catch (RpcException ex)
        {
            outcome = $"Acknowledge failed with {ex.StatusCode}";
        }

        Record(name, 1, d.MessageId, d.Attempt, outcome);
        var failedAt = DateTimeOffset.UtcNow;
        d = await Expect(receiver, name);
        Record(name, 2, d.MessageId, d.Attempt, $"redelivered {(d.ReceivedAt - failedAt).TotalSeconds:F1} s after the failed Acknowledge; ack");
        await receiver.Ack(d.AckId);
        await receiver.Close();
    }

    // Acknowledging an ack ID whose lease already expired, after the message was redelivered.
    static async Task StaleAcknowledge(Infra infra)
    {
        const string name = nameof(StaleAcknowledge);
        var setup = await infra.CreateWithDeadLetter("staleack");
        var receiver = new StreamReceiver(infra.Subscriber, setup.Subscription, streamAckDeadlineSeconds: 10);
        receiver.Open();
        await infra.Publish(setup.Topic, name);

        var stale = await Expect(receiver, name);
        Record(name, 1, stale.MessageId, stale.Attempt, "received; not completed");
        var current = await Expect(receiver, name);
        string outcome;
        try
        {
            await receiver.Ack(stale.AckId);
            outcome = "Acknowledge with the first ack ID succeeded";
        }
        catch (RpcException ex)
        {
            outcome = $"Acknowledge with the first ack ID failed with {ex.StatusCode}";
        }

        Record(name, 2, current.MessageId, current.Attempt, $"redelivered after expiry; {outcome}; current delivery left to expire");
        var next = await receiver.Next(TimeSpan.FromSeconds(40));
        Record(name, 3, next?.MessageId ?? "-", next?.Attempt ?? 0, next is null ? "not redelivered within 40 s: the stale ack acknowledged the message" : "redelivered: the stale ack did not acknowledge the message; ack");
        if (next is not null)
        {
            await receiver.Ack(next.AckId);
        }

        await receiver.Close();
    }
}