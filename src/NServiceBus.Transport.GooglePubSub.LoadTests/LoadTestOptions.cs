namespace NServiceBus.Transport.GooglePubSub.LoadTests;

enum LoadMode
{
    Steady,
    Burst
}

sealed record LoadTestOptions
{
    public required string ProjectId { get; init; }
    public LoadMode Mode { get; init; } = LoadMode.Steady;
    public int Rate { get; init; } = 500;
    public int DurationSeconds { get; init; } = 1800;
    public int Count { get; init; } = 100_000;
    public int FailurePercent { get; init; }
    public int? Concurrency { get; init; }
    public int MaxInFlightSends { get; init; } = 2_000;
    public int StallTimeoutSeconds { get; init; } = 300;
    public int LingerSeconds { get; init; } = 30;
    public int EventTypes { get; init; }
    public string OutputDirectory { get; init; } = "results";
    public bool KeepResources { get; init; }

    public long ExpectedMessages => Mode == LoadMode.Steady ? (long)Rate * DurationSeconds : Count;

    public static LoadTestOptions Parse(string[] args)
    {
        var values = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var flags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        for (var i = 0; i < args.Length; i++)
        {
            if (!args[i].StartsWith("--", StringComparison.Ordinal))
            {
                throw new ArgumentException($"Unexpected argument '{args[i]}'.");
            }

            var name = args[i][2..];

            if (Flags.Contains(name))
            {
                flags.Add(name);
            }
            else if (!Values.Contains(name))
            {
                throw new ArgumentException($"Unknown option '--{name}'.");
            }
            else if (i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal))
            {
                values[name] = args[++i];
            }
            else
            {
                throw new ArgumentException($"Option '--{name}' needs a value.");
            }
        }

        var projectId = values.GetValueOrDefault("project") ?? Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT");

        if (string.IsNullOrWhiteSpace(projectId))
        {
            throw new ArgumentException("Set --project or the GOOGLE_CLOUD_PROJECT environment variable.");
        }

        var defaults = new LoadTestOptions { ProjectId = projectId };

        var options = defaults with
        {
            Mode = values.TryGetValue("mode", out var mode) ? Enum.Parse<LoadMode>(mode, ignoreCase: true) : defaults.Mode,
            Rate = Int(values, "rate", defaults.Rate),
            DurationSeconds = Int(values, "duration-seconds", defaults.DurationSeconds),
            Count = Int(values, "count", defaults.Count),
            FailurePercent = Int(values, "failure-percent", defaults.FailurePercent),
            Concurrency = values.TryGetValue("concurrency", out var concurrency) ? int.Parse(concurrency) : null,
            MaxInFlightSends = Int(values, "max-in-flight-sends", defaults.MaxInFlightSends),
            StallTimeoutSeconds = Int(values, "stall-timeout-seconds", defaults.StallTimeoutSeconds),
            LingerSeconds = Int(values, "linger-seconds", defaults.LingerSeconds),
            EventTypes = Int(values, "event-types", defaults.EventTypes),
            OutputDirectory = values.GetValueOrDefault("output") ?? defaults.OutputDirectory,
            KeepResources = flags.Contains("keep-resources")
        };

        RequireAtLeast(options.Rate, 1, "rate");
        RequireAtLeast(options.DurationSeconds, 1, "duration-seconds");
        RequireAtLeast(options.Count, 1, "count");
        RequireAtLeast(options.Concurrency ?? 1, 1, "concurrency");
        RequireAtLeast(options.MaxInFlightSends, 1, "max-in-flight-sends");
        RequireAtLeast(options.StallTimeoutSeconds, 1, "stall-timeout-seconds");
        RequireAtLeast(options.LingerSeconds, 0, "linger-seconds");
        RequireAtLeast(options.EventTypes, 0, "event-types");

        if (options.FailurePercent is < 0 or > 100)
        {
            throw new ArgumentException("--failure-percent must be between 0 and 100.");
        }

        return options;
    }

    static readonly HashSet<string> Flags = new(StringComparer.OrdinalIgnoreCase) { "keep-resources" };

    static readonly HashSet<string> Values = new(StringComparer.OrdinalIgnoreCase)
    {
        "project", "mode", "rate", "duration-seconds", "count", "failure-percent", "concurrency",
        "max-in-flight-sends", "stall-timeout-seconds", "linger-seconds", "event-types", "output"
    };

    static void RequireAtLeast(int value, int minimum, string name)
    {
        if (value < minimum)
        {
            throw new ArgumentException($"--{name} must be at least {minimum}.");
        }
    }

    static int Int(Dictionary<string, string> values, string name, int fallback) =>
        values.TryGetValue(name, out var value) ? int.Parse(value) : fallback;
}
