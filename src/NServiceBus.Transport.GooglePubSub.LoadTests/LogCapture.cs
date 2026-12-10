namespace NServiceBus.Transport.GooglePubSub.LoadTests;

using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

/// <summary>
/// Counts warning and error log entries, grouped by category, level, and event ID when there is one, and keeps the first message of each group.
/// </summary>
sealed class LogCapture : ILoggerProvider
{
    readonly ConcurrentDictionary<string, LogGroup> groups = new();
    readonly ConcurrentQueue<string> criticalErrors = new();

    public IReadOnlyCollection<LogGroup> Groups => [.. groups.Values.OrderByDescending(g => g.Level).ThenByDescending(g => g.Count)];
    public IReadOnlyCollection<string> CriticalErrors => [.. criticalErrors];

    public void RecordCriticalError(string message, Exception exception) => criticalErrors.Enqueue($"{message} {exception.GetType().Name}: {exception.Message}");

    public ILogger CreateLogger(string categoryName) => new CapturingLogger(this, categoryName);

    public void Dispose()
    {
    }

    void Record(string category, LogLevel level, EventId eventId, string message, Exception? exception)
    {
        // NServiceBus core logs preformatted text with no event ID, so its entries group by category and level.
        var hasEvent = eventId.Id != 0 || eventId.Name != null;
        var key = hasEvent ? $"{category}|{level}|{eventId.Id}|{eventId.Name}" : $"{category}|{level}";
        var eventName = hasEvent ? eventId.Name ?? eventId.Id.ToString() : null;

        var group = groups.GetOrAdd(key, _ => new LogGroup(category, level, eventName, FirstMessage(message, exception)));
        group.Increment();
    }

    static string FirstMessage(string message, Exception? exception) =>
        exception is null ? Truncate(message, 400) : Truncate($"{message} {exception.GetType().Name}: {exception.Message}", 400);

    static string Truncate(string value, int length) => value.Length <= length ? value : value[..length] + "...";

    sealed class CapturingLogger(LogCapture capture, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
            {
                capture.Record(category, logLevel, eventId, formatter(state, exception), exception);
            }
        }
    }
}

sealed class LogGroup(string category, LogLevel level, string? eventName, string firstMessage)
{
    long count;

    public string Category { get; } = category;
    public LogLevel Level { get; } = level;
    public string? EventName { get; } = eventName;
    public string FirstMessage { get; } = firstMessage;
    public long Count => Interlocked.Read(ref count);

    public void Increment() => Interlocked.Increment(ref count);
}
