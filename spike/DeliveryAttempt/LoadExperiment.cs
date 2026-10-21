using System.Collections.Concurrent;
using System.Globalization;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Question 2: is delivery_attempt consistent when several processes receive from one subscription?
/// Workers run as separate processes and log every delivery. Each worker restarts its pump every
/// 60 seconds, which nacks deliveries still waiting for a slot, and reconnects its stream every 25 seconds.
/// </summary>
static class LoadExperiment
{
    const int TargetAttempt = 6;
    const int MaxOutstanding = 50;
    const int Concurrency = 8;
    static readonly string[] Plans = (Environment.GetEnvironmentVariable("SPIKE_PLANS") ?? "nack,delay,expire,mixed").Split(',');

    static DeadLetterSetup Names(Infra infra) => new(infra.Topic("load"), infra.Sub("load"), infra.Topic("load-dlt"), infra.Sub("load-dlt"));

    public static async Task Setup(Infra infra)
    {
        await infra.CreateWithDeadLetter("load", maxDeliveryAttempts: 100, ackDeadlineSeconds: 10);
        Console.WriteLine($"Created {infra.Name("load")} with max_delivery_attempts = 100");
    }

    public static async Task Publish(Infra infra, int count)
    {
        var ids = await infra.PublishMany(Names(infra).Topic, count, i => new Dictionary<string, string> { ["plan"] = Plans[i % Plans.Length] });
        Console.WriteLine($"Published {ids.Count} messages");
    }

    public static async Task Worker(Infra infra, string worker, TimeSpan duration)
    {
        var output = Environment.GetEnvironmentVariable("SPIKE_OUT") ?? ".";
        Directory.CreateDirectory(output);
        await using var log = new StreamWriter(Path.Combine(output, $"load-{worker}.csv"), append: true) { AutoFlush = true };
        var logLock = new object();
        void Log(Delivery d, string action, DateTimeOffset completedAt, string pump) =>
            WriteLine($"{worker},{pump},{d.MessageId},{d.Attempt},{d.Message.Message.Attributes["plan"]},{d.ReceivedAt.ToUnixTimeMilliseconds()},{completedAt.ToUnixTimeMilliseconds()},{action},{d.StreamNumber}");
        void WriteLine(string line)
        {
            lock (logLock)
            {
                log.WriteLine(line);
            }
        }

        var subscription = Names(infra).Subscription;
        var end = DateTimeOffset.UtcNow + duration;
        var pumpNumber = 0;
        while (DateTimeOffset.UtcNow < end)
        {
            var pump = $"p{++pumpNumber}";
            var receiver = new StreamReceiver(infra.Subscriber, subscription, MaxOutstanding, streamAckDeadlineSeconds: 10);
            var slots = new SemaphoreSlim(Concurrency);
            var stopping = new CancellationTokenSource();
            var tasks = new ConcurrentDictionary<Task, bool>();
            receiver.Open(reconnect: true);

            var pumpEnd = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(60);
            var nextReconnect = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(25);
            while (DateTimeOffset.UtcNow < pumpEnd && DateTimeOffset.UtcNow < end)
            {
                if (DateTimeOffset.UtcNow >= nextReconnect)
                {
                    await receiver.Close();
                    receiver.Open(reconnect: true);
                    nextReconnect = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(25);
                }

                var d = await receiver.Next(TimeSpan.FromSeconds(1));
                if (d is null)
                {
                    continue;
                }

                var task = Process(d);
                tasks[task] = true;
                _ = task.ContinueWith(t => tasks.TryRemove(t, out _), TaskScheduler.Default);
            }

            // Stop like the pump: cancel the stream, nack deliveries waiting for a slot, let running ones finish.
            await receiver.Close();
            await stopping.CancelAsync();
            while (receiver.Reader.TryRead(out var waiting))
            {
                await receiver.Nack(waiting.AckId);
                Log(waiting, "shutdown-nack", DateTimeOffset.UtcNow, pump);
            }

            await Task.WhenAll(tasks.Keys);

            async Task Process(Delivery d)
            {
                try
                {
                    await slots.WaitAsync(stopping.Token);
                }
                catch (OperationCanceledException)
                {
                    await receiver.Nack(d.AckId);
                    Log(d, "shutdown-nack", DateTimeOffset.UtcNow, pump);
                    return;
                }

                try
                {
                    await Task.Delay(Random.Shared.Next(0, 200));
                    var plan = d.Message.Message.Attributes["plan"];
                    var action = d.Attempt >= TargetAttempt ? "ack" : plan switch
                    {
                        "nack" => "nack",
                        "delay" => "delay",
                        "expire" => "expire",
                        _ => d.Attempt % 2 == 1 ? "nack" : "delay"
                    };

                    try
                    {
                        switch (action)
                        {
                            case "ack":
                                await receiver.Ack(d.AckId);
                                break;
                            case "nack":
                                await receiver.Nack(d.AckId);
                                break;
                            case "delay":
                                await receiver.ModifyAckDeadline(d.AckId, 2);
                                break;
                        }
                    }
                    catch (Exception ex)
                    {
                        action += $"-failed:{ex.GetType().Name}";
                    }

                    Log(d, action, DateTimeOffset.UtcNow, pump);
                }
                finally
                {
                    slots.Release();
                }
            }
        }
    }

    public static async Task CheckDeadLetter(Infra infra)
    {
        var names = Names(infra);
        var forwarded = await infra.Drain(names.DeadLetterSubscription, TimeSpan.FromSeconds(15));
        Console.WriteLine($"Dead-lettered: {forwarded.Count}.");
    }

    public static void Analyze(string[] files)
    {
        var rows = files.SelectMany(File.ReadLines)
            .Select(l => l.Split(','))
            .Select(p => new Row(p[0], p[1], p[2], int.Parse(p[3], CultureInfo.InvariantCulture), p[4], long.Parse(p[5], CultureInfo.InvariantCulture), long.Parse(p[6], CultureInfo.InvariantCulture), p[7]))
            .ToList();

        var byMessage = rows.GroupBy(r => r.MessageId).ToList();
        Console.WriteLine($"Deliveries: {rows.Count}. Messages: {byMessage.Count}. Workers: {string.Join(", ", rows.Select(r => r.Worker).Distinct().Order())}");
        Console.WriteLine($"Deliveries per worker: {string.Join(", ", rows.GroupBy(r => r.Worker).OrderBy(g => g.Key).Select(g => $"{g.Key} {g.Count()}"))}");
        Console.WriteLine($"Actions: {string.Join(", ", rows.GroupBy(r => r.Action).OrderBy(g => g.Key).Select(g => $"{g.Key} {g.Count()}"))}");

        int steps = 0, increments = 0, repeats = 0, skips = 0, decreases = 0, firstNotOne = 0, afterAck = 0, overlapping = 0, crossWorker = 0, crossWorkerSteps = 0;
        var skipSizes = new Dictionary<int, int>();
        var differenceFromObserved = new Dictionary<int, int>();
        var examples = new HashSet<string>();
        var exampleLines = new List<string>();
        var byCause = new Dictionary<string, int[]>();
        foreach (var g in byMessage)
        {
            var ordered = g.OrderBy(r => r.ReceivedAt).ToList();
            if (ordered[0].Attempt != 1)
            {
                firstNotOne++;
            }

            for (var i = 0; i < ordered.Count; i++)
            {
                var diff = ordered[i].Attempt - (i + 1);
                differenceFromObserved[diff] = differenceFromObserved.GetValueOrDefault(diff) + 1;
                if (i == 0)
                {
                    continue;
                }

                var prev = ordered[i - 1];
                var cur = ordered[i];
                steps++;
                if (cur.Worker != prev.Worker)
                {
                    crossWorkerSteps++;
                }

                if (prev.Action == "ack")
                {
                    afterAck++;
                }

                if (cur.ReceivedAt < prev.CompletedAt)
                {
                    overlapping++;
                }

                var step = cur.Attempt - prev.Attempt;
                if (step == 1)
                {
                    increments++;
                }
                else if (step == 0)
                {
                    repeats++;
                }
                else if (step > 1)
                {
                    skips++;
                    skipSizes[step] = skipSizes.GetValueOrDefault(step) + 1;
                }
                else
                {
                    decreases++;
                }

                var cause = prev.Action;
                var counts = byCause.TryGetValue(cause, out var c) ? c : byCause[cause] = new int[4];
                counts[step == 1 ? 0 : step == 0 ? 1 : step > 1 ? 2 : 3]++;

                if (step != 1 && cur.Plan != "expire" && examples.Add(g.Key) && examples.Count <= 10)
                {
                    exampleLines.Add($"{g.Key} ({cur.Plan}): {string.Join(" ", ordered.Select(r => $"{r.Attempt}/{r.Worker}/{r.Action}"))}");
                }
            }

            if (ordered.Select(r => r.Worker).Distinct().Count() > 1)
            {
                crossWorker++;
            }
        }

        Console.WriteLine($"Consecutive delivery pairs: {steps}. +1: {increments}. Repeated: {repeats}. Skipped: {skips} ({string.Join(", ", skipSizes.OrderBy(k => k.Key).Select(k => $"+{k.Key}: {k.Value}"))}). Decreased: {decreases}.");
        Console.WriteLine($"Pairs where the next delivery went to another worker: {crossWorkerSteps}. Messages seen by more than one worker: {crossWorker}.");
        Console.WriteLine($"First delivery with delivery_attempt != 1: {firstNotOne}. Deliveries after an ack: {afterAck}. Deliveries received before the previous one was completed: {overlapping}.");
        Console.WriteLine($"delivery_attempt minus observed delivery number: {string.Join(", ", differenceFromObserved.OrderBy(k => k.Key).Select(k => $"{k.Key}: {k.Value}"))}");
        Console.WriteLine($"Per plan, deliveries per message: {string.Join(", ", byMessage.GroupBy(g => g.First().Plan).OrderBy(p => p.Key).Select(p => $"{p.Key} {p.Average(m => m.Count()):F2}"))}");
        Console.WriteLine($"Messages acknowledged: {byMessage.Count(g => g.Any(r => r.Action == "ack"))}");
        Console.WriteLine("| Completion of the previous delivery | Pairs | +1 | Repeated | Skipped | Decreased |");
        Console.WriteLine("|---|---:|---:|---:|---:|---:|");
        foreach (var (cause, c) in byCause.OrderBy(k => k.Key))
        {
            Console.WriteLine($"| {cause} | {c.Sum()} | {c[0]} | {c[1]} | {c[2]} | {c[3]} |");
        }

        Console.WriteLine("Examples outside the expire plan:");
        foreach (var e in exampleLines)
        {
            Console.WriteLine("  " + e);
        }
    }

    sealed record Row(string Worker, string Pump, string MessageId, int Attempt, string Plan, long ReceivedAt, long CompletedAt, string Action);
}