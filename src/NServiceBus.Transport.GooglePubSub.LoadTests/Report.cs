namespace NServiceBus.Transport.GooglePubSub.LoadTests;

using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Logging;

static class Report
{
    // Pub/Sub delivers at least once, so a few duplicates are expected; more than this suggests lost acks.
    const double MaxDuplicateRatio = 0.001;

    public static async Task<bool> Write(RunResult result, CancellationToken cancellationToken = default)
    {
        var tracker = LoadRun.Tracker;
        var (missing, duplicated, duplicateDeliveries, unmarked) = tracker.Reconcile(result.HighestSequence);
        var latencies = tracker.Latencies(result.HighestSequence);
        var sent = tracker.SentCount;
        var errorLogs = result.Logs.Groups.Where(g => g.Level >= LogLevel.Error).Sum(g => g.Count);
        var memory = MemoryGrowth(result);

        var checks = new List<Check>
        {
            new("All sends succeeded", tracker.SendFailures == 0, $"{tracker.SendFailures:N0} failed sends"),
            new("Nothing missing", missing == 0, $"{missing:N0} of {sent:N0} sent messages never handled"),
            new("Duplicates rare", duplicated <= sent * MaxDuplicateRatio, $"{duplicated:N0} messages handled more than once ({duplicateDeliveries:N0} extra deliveries), limit {sent * MaxDuplicateRatio:N0}"),
            new("Backlog drained", result.Drained, $"drained in {result.DrainDuration.TotalSeconds:F1} s after producing ended"),
            new("No critical errors", result.Logs.CriticalErrors.Count == 0, $"{result.Logs.CriticalErrors.Count} critical errors"),
            new("No error log entries", errorLogs == 0, $"{errorLogs:N0} error entries"),
        };

        if (result.Options.EventTypes > 0)
        {
            checks.Add(new("Event types delivered", result.EventTypesDelivered == result.Options.EventTypes, $"{result.EventTypesDelivered:N0} of {result.Options.EventTypes:N0} subscribed event types delivered"));
        }

        if (memory is not null)
        {
            checks.Add(new("Memory flat", memory.Flat, $"working set {memory.EarlyMb:N0} MB early, {memory.LateMb:N0} MB late in the producing phase"));
        }

        var passed = checks.All(c => c.Passed);

        var summary = new Summary(
            DateTime.UtcNow,
            result.ResourceNamePrefix,
            result.Options,
            passed,
            checks,
            new Counts(sent, tracker.SendFailures, tracker.UniqueHandled, tracker.TotalHandled, missing, duplicated, duplicateDeliveries, unmarked, tracker.InjectedFailures),
            new Timings(
                result.Startup.TotalSeconds,
                result.ProduceDuration.TotalSeconds,
                result.DrainDuration.TotalSeconds,
                result.StopDuration.TotalSeconds,
                result.Restart.TotalSeconds,
                sent / Math.Max(result.ProduceDuration.TotalSeconds, 0.001)),
            new Latency(
                Percentile(latencies, 0.50),
                Percentile(latencies, 0.95),
                Percentile(latencies, 0.99),
                latencies.Length == 0 ? 0 : latencies[^1]),
            result.FirstSendError,
            [.. result.Logs.CriticalErrors],
            [.. result.Logs.Groups.Select(g => new LogSummary(g.Level.ToString(), g.Category, g.EventName, g.Count, g.FirstMessage))],
            result.Samples);

        PrintConsole(summary);

        Directory.CreateDirectory(result.Options.OutputDirectory);
        var path = Path.Combine(result.Options.OutputDirectory, $"{result.ResourceNamePrefix.TrimEnd('-')}-{result.Options.Mode.ToString().ToLowerInvariant()}.json");
        var stream = File.Create(path);
        await using (stream.ConfigureAwait(false))
        {
            await JsonSerializer.SerializeAsync(stream, summary, JsonOptions, cancellationToken).ConfigureAwait(false);
        }

        Console.WriteLine($"Results written to {Path.GetFullPath(path)}");

        return passed;
    }

    static MemoryCheck? MemoryGrowth(RunResult result)
    {
        if (result.Options.Mode != LoadMode.Steady)
        {
            return null;
        }

        // Skips the first fifth of the producing phase, while caches and connection pools warm up.
        var producing = result.Samples.Where(s => s.Phase == "producing").ToList();
        var settled = producing.Skip(producing.Count / 5).ToList();

        if (settled.Count < 6)
        {
            return null;
        }

        var third = settled.Count / 3;
        var early = settled.Take(third).Average(s => s.WorkingSetMb);
        var late = settled.TakeLast(third).Average(s => s.WorkingSetMb);

        return new MemoryCheck(early, late, late <= (early * 1.25) + 64);
    }

    static double Percentile(float[] sorted, double percentile) =>
        sorted.Length == 0 ? 0 : Math.Round(sorted[(int)Math.Min(sorted.Length - 1, Math.Ceiling(percentile * sorted.Length) - 1)], 1);

    static void PrintConsole(Summary summary)
    {
        Console.WriteLine();
        Console.WriteLine($"Run {summary.ResourceNamePrefix.TrimEnd('-')} ({summary.Options.Mode}): {(summary.Passed ? "PASSED" : "FAILED")}");
        Console.WriteLine();

        foreach (var check in summary.Checks)
        {
            Console.WriteLine($"  [{(check.Passed ? "pass" : "FAIL")}] {check.Name,-22} {check.Detail}");
        }

        Console.WriteLine();
        Console.WriteLine($"  Sent {summary.Counts.Sent:N0} in {summary.Timings.ProduceSeconds:F0} s ({summary.Timings.AchievedSendRate:F0}/s), handled {summary.Counts.UniqueHandled:N0}, injected failures {summary.Counts.InjectedFailures:N0}");
        Console.WriteLine($"  Startup {summary.Timings.StartupSeconds:F1} s, stop {summary.Timings.StopSeconds:F1} s, restart {summary.Timings.RestartSeconds:F1} s");
        Console.WriteLine($"  Latency ms: p50 {summary.Latency.P50Ms}, p95 {summary.Latency.P95Ms}, p99 {summary.Latency.P99Ms}, max {summary.Latency.MaxMs:F0}");

        if (summary.FirstSendError is not null)
        {
            Console.WriteLine($"  First send error: {summary.FirstSendError}");
        }

        foreach (var log in summary.Logs)
        {
            Console.WriteLine($"  {log.Level} x{log.Count:N0} {log.Category}{(log.EventName is null ? "" : $" {log.EventName}")}: {log.FirstMessage}");
        }

        Console.WriteLine();
    }

    static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        Converters = { new JsonStringEnumConverter() }
    };

    sealed record Check(string Name, bool Passed, string Detail);
    sealed record MemoryCheck(double EarlyMb, double LateMb, bool Flat);
    sealed record Counts(long Sent, long SendFailures, long UniqueHandled, long TotalHandled, long Missing, long Duplicated, long DuplicateDeliveries, long HandledButNotMarkedSent, long InjectedFailures);
    sealed record Timings(double StartupSeconds, double ProduceSeconds, double DrainSeconds, double StopSeconds, double RestartSeconds, double AchievedSendRate);
    sealed record Latency(double P50Ms, double P95Ms, double P99Ms, double MaxMs);
    sealed record LogSummary(string Level, string Category, string? EventName, long Count, string FirstMessage);

    sealed record Summary(
        DateTime CompletedUtc,
        string ResourceNamePrefix,
        LoadTestOptions Options,
        bool Passed,
        IReadOnlyList<Check> Checks,
        Counts Counts,
        Timings Timings,
        Latency Latency,
        string? FirstSendError,
        IReadOnlyList<string> CriticalErrors,
        IReadOnlyList<LogSummary> Logs,
        IReadOnlyList<Sample> Samples);
}
