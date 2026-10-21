// Spike: Pub/Sub delivery_attempt and dead-letter policies. See README.md.
var command = args.Length > 0 ? args[0] : "help";
var projectId = Environment.GetEnvironmentVariable("SPIKE_PROJECT") ?? throw new InvalidOperationException("Set SPIKE_PROJECT.");
var runId = Environment.GetEnvironmentVariable("SPIKE_RUN") ?? DateTime.UtcNow.ToString("MMddHHmmss");
var infra = new Infra(projectId, runId);

switch (command)
{
    case "events":
        await EventsExperiment.Run(infra);
        break;
    case "expiry":
        await ExpiryExperiment.Run(infra);
        break;
    case "update":
        await UpdateExperiment.Run(infra);
        break;
    case "endpoint-prepare":
        // The endpoint's input subscription, created before the installer runs, so it has a dead-letter policy.
        await infra.CreateWithDeadLetter("ep", maxDeliveryAttempts: 100);
        Console.WriteLine($"Prepared {infra.Name("ep")}");
        break;
    case "nack-loop":
        // Publishes one message, then nacks every delivery and prints delivery_attempt. For subscriptions set up with gcloud.
        {
            var sub = infra.Sub(args[1]);
            var count = int.Parse(args[2]);
            var topic = (await infra.Subscriber.GetSubscriptionAsync(sub)).TopicAsTopicName;
            var receiver = new StreamReceiver(infra.Subscriber, sub);
            receiver.Open();
            await infra.Publish(topic, "nack-loop");
            var values = new List<int>();
            while (values.Count < count && await receiver.Next(TimeSpan.FromSeconds(60)) is { } d)
            {
                values.Add(d.Attempt);
                await receiver.Nack(d.AckId);
            }

            await receiver.Close();
            Console.WriteLine($"{args[1]}: delivery_attempt values {string.Join(", ", values)}");
        }

        break;
    case "set-dlp":
        // Adds a dead-letter policy to an existing subscription through the API, with the same request as the update experiment.
        await infra.Subscriber.UpdateSubscriptionAsync(new Google.Cloud.PubSub.V1.UpdateSubscriptionRequest
        {
            Subscription = new Google.Cloud.PubSub.V1.Subscription
            {
                SubscriptionName = infra.Sub(args[1]),
                DeadLetterPolicy = new Google.Cloud.PubSub.V1.DeadLetterPolicy { DeadLetterTopic = infra.Topic(args[2]).ToString(), MaxDeliveryAttempts = int.Parse(args[3]) }
            },
            UpdateMask = new Google.Protobuf.WellKnownTypes.FieldMask { Paths = { "dead_letter_policy" } }
        });
        Console.WriteLine($"Dead-letter policy set on {infra.Name(args[1])}");
        break;
    case "create-plain":
        // A subscription like the installer creates, without a dead-letter policy, and its dead-letter topic with roles granted.
        {
            var topic = await infra.CreateTopic(args[1]);
            var dlt = await infra.CreateTopic(args[1] + "-dlt");
            await infra.CreateSubscription(args[1] + "-dlt", dlt);
            var sub = await infra.CreateSubscription(args[1], topic);
            await infra.GrantDeadLetterRoles(dlt, sub);
            Console.WriteLine($"Created {infra.Name(args[1])}");
        }

        break;
    case "drain":
        foreach (var suffix in args[1..])
        {
            var drained = await infra.Drain(infra.Sub(suffix), TimeSpan.FromSeconds(15));
            Console.WriteLine($"{suffix}: {drained.Count} messages");
            foreach (var m in drained)
            {
                Console.WriteLine($"  delivery_attempt {m.DeliveryAttempt}, published {m.Message.PublishTime.ToDateTimeOffset():O}, attributes {string.Join(", ", m.Message.Attributes.Where(a => a.Key != "CloudPubSubDeadLetterSourceSubscriptionProject").Select(a => $"{a.Key}={a.Value}"))}");
            }
        }

        break;
    case "limits":
        await LimitsExperiment.Run(infra);
        break;
    case "retention":
        await RetentionExperiment.Run(infra);
        break;
    case "load-setup":
        await LoadExperiment.Setup(infra);
        break;
    case "load-publish":
        await LoadExperiment.Publish(infra, int.Parse(args[1]));
        break;
    case "load-worker":
        await LoadExperiment.Worker(infra, args[1], TimeSpan.FromSeconds(int.Parse(args[2])));
        break;
    case "load-analyze":
        LoadExperiment.Analyze(args[1..]);
        break;
    case "load-dlt":
        await LoadExperiment.CheckDeadLetter(infra);
        break;
    case "cleanup":
        var prefix = args.Length > 1 ? args[1] : Infra.Prefix;
        if (!prefix.StartsWith(Infra.Prefix, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Cleanup only deletes resources that start with {Infra.Prefix}.");
        }

        var (subscriptions, topics) = await infra.DeleteAll(prefix);
        Console.WriteLine($"Deleted {subscriptions.Count} subscriptions and {topics.Count} topics.");
        foreach (var name in subscriptions.Concat(topics))
        {
            Console.WriteLine(name);
        }

        break;
    default:
        Console.WriteLine("Commands: events, limits, retention, load-setup, load-publish <count>, load-worker <name> <seconds>, load-analyze <files>, load-dlt, cleanup [prefix]");
        break;
}