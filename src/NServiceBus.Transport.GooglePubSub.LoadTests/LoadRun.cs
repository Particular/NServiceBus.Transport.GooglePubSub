namespace NServiceBus.Transport.GooglePubSub.LoadTests;

using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Console;

// What a run checks and how to run it: docs/load-testing.md
sealed class LoadRun(LoadTestOptions options, string resourceNamePrefix)
{
    // The handler has no way to receive per-run state through NServiceBus, so the run publishes its tracker here.
    public static Tracker Tracker { get; private set; } = new(1, 0);

    readonly LogCapture logCapture = new();
    readonly List<Sample> samples = [];
    readonly Stopwatch clock = new();
    long inFlightSends;
    long highestSequence;
    string? firstSendError;
    string phase = "starting";

    public async Task<RunResult> Execute(CancellationToken cancellationToken = default)
    {
        Tracker = new Tracker(options.ExpectedMessages, options.FailurePercent);
        var (startupEventTypes, startupHandlerTypes) = StartupEvents.Create(options.EventTypes);

        using var host = BuildHost(startupHandlerTypes);

        clock.Start();
        await host.StartAsync(cancellationToken).ConfigureAwait(false);
        var startup = clock.Elapsed;
        Console.WriteLine($"Endpoint started in {startup.TotalSeconds:F1} s. Resource prefix: {resourceNamePrefix}");

        using var samplerCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var sampler = Sample(samplerCancellation.Token);

        var session = host.Services.GetRequiredService<IMessageSession>();

        var eventTypesDelivered = await DeliverStartupEvents(session, startupEventTypes, cancellationToken).ConfigureAwait(false);

        phase = "producing";
        var produceStarted = clock.Elapsed;
        await Produce(session, cancellationToken).ConfigureAwait(false);
        var produceDuration = clock.Elapsed - produceStarted;

        phase = "draining";
        var drainStarted = clock.Elapsed;
        var drained = await Drain(cancellationToken).ConfigureAwait(false);
        var drainDuration = clock.Elapsed - drainStarted;

        phase = "lingering";
        await Task.Delay(TimeSpan.FromSeconds(options.LingerSeconds), cancellationToken).ConfigureAwait(false);

        phase = "stopping";
        var stopStarted = clock.Elapsed;
        using (var stopTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(120)))
        {
            await host.StopAsync(stopTimeout.Token).ConfigureAwait(false);
        }

        var stopDuration = clock.Elapsed - stopStarted;

        phase = "restarting";
        var restart = await Restart(startupHandlerTypes, cancellationToken).ConfigureAwait(false);

        await samplerCancellation.CancelAsync().ConfigureAwait(false);
        await sampler.ConfigureAwait(false);

        return new RunResult(
            options,
            resourceNamePrefix,
            startup,
            eventTypesDelivered,
            produceDuration,
            drained,
            drainDuration,
            stopDuration,
            restart,
            Interlocked.Read(ref highestSequence),
            firstSendError,
            logCapture,
            samples);
    }

    IHost BuildHost(IReadOnlyList<Type> startupHandlerTypes)
    {
        var builder = Host.CreateApplicationBuilder();

        builder.Logging.ClearProviders();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Logging.AddSimpleConsole(console =>
        {
            console.SingleLine = true;
            console.TimestampFormat = "HH:mm:ss ";
        });
        builder.Logging.AddProvider(logCapture);

        // Injected failures log one delayed-retry warning each; the report still counts them.
        builder.Logging.AddFilter<ConsoleLoggerProvider>("NServiceBus.DelayedRetry", LogLevel.Error);

        var configuration = new EndpointConfiguration("LoadTest");
        configuration.UseSerialization<SystemJsonSerializer>();
        configuration.EnableInstallers();
        configuration.SendFailedMessagesTo("error");

        // One delayed retry, so each injected failure exercises the transport's ack-deadline delayed retry.
        var recoverability = configuration.Recoverability();
        recoverability.Immediate(immediate => immediate.NumberOfRetries(0));
        recoverability.Delayed(delayed => delayed.NumberOfRetries(1).TimeIncrease(TimeSpan.FromSeconds(10)));

        if (options.Concurrency is { } concurrency)
        {
            configuration.LimitMessageProcessingConcurrencyTo(concurrency);
        }

        configuration.DefineCriticalErrorAction((context, _) =>
        {
            logCapture.RecordCriticalError(context.Error, context.Exception);
            return Task.CompletedTask;
        });

        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions
        {
            ProjectId = options.ProjectId,
            ResourceNamePrefix = resourceNamePrefix
        });
        configuration.UseTransport(transport);

        var addHandler = typeof(MessageHandlerRegistrationExtensions).GetMethod(nameof(MessageHandlerRegistrationExtensions.AddHandler))!;
        foreach (var handlerType in startupHandlerTypes)
        {
            addHandler.MakeGenericMethod(handlerType).Invoke(null, [configuration]);
        }

        builder.Services.AddNServiceBusEndpoint(configuration);

        return builder.Build();
    }

    // Publishes one event of each generated type and waits until every type is handled, which shows
    // that the endpoint subscribed to all of them.
    async Task<int> DeliverStartupEvents(IMessageSession session, IReadOnlyList<Type> eventTypes, CancellationToken cancellationToken)
    {
        if (eventTypes.Count == 0)
        {
            return 0;
        }

        phase = "events";
        await Task.WhenAll(eventTypes.Select(type => session.Publish(Activator.CreateInstance(type)!, cancellationToken))).ConfigureAwait(false);

        var deadline = Stopwatch.StartNew();
        while (StartupEvents.HandledTypes < eventTypes.Count && deadline.Elapsed < TimeSpan.FromSeconds(options.StallTimeoutSeconds))
        {
            await Task.Delay(500, cancellationToken).ConfigureAwait(false);
        }

        Console.WriteLine($"{StartupEvents.HandledTypes} of {eventTypes.Count} event types delivered in {deadline.Elapsed.TotalSeconds:F1} s.");
        return StartupEvents.HandledTypes;
    }

    // The first start created every topic and subscription, so this start measures one that finds them in place.
    async Task<TimeSpan> Restart(IReadOnlyList<Type> startupHandlerTypes, CancellationToken cancellationToken)
    {
        using var host = BuildHost(startupHandlerTypes);

        var started = clock.Elapsed;
        await host.StartAsync(cancellationToken).ConfigureAwait(false);
        var restart = clock.Elapsed - started;
        Console.WriteLine($"Endpoint restarted in {restart.TotalSeconds:F1} s.");

        using var stopTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(120));
        await host.StopAsync(stopTimeout.Token).ConfigureAwait(false);

        return restart;
    }

    async Task Produce(IMessageSession session, CancellationToken cancellationToken)
    {
        var total = options.ExpectedMessages;
        using var gate = new SemaphoreSlim(options.MaxInFlightSends);
        var started = Stopwatch.StartNew();
        long next = 0;

        while (next < total)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // The target follows elapsed time, so a slow send does not lower the offered rate.
            var target = options.Mode == LoadMode.Burst
                ? total
                : Math.Min(total, (long)(started.Elapsed.TotalSeconds * options.Rate));

            while (next < target)
            {
                await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
                var sequence = next++;
                Interlocked.Increment(ref inFlightSends);
                Interlocked.Exchange(ref highestSequence, next);
                _ = SendOne(session, sequence, gate, cancellationToken);
            }

            if (options.Mode == LoadMode.Steady)
            {
                await Task.Delay(5, cancellationToken).ConfigureAwait(false);
            }
        }

        while (Interlocked.Read(ref inFlightSends) > 0)
        {
            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
        }
    }

    async Task SendOne(IMessageSession session, long sequence, SemaphoreSlim gate, CancellationToken cancellationToken)
    {
        try
        {
            // Taken after the in-flight cap is acquired, so latency excludes time spent waiting for a slot.
            var sentAt = DateTime.UtcNow.Ticks;

            // Alternating covers both the endpoint's input topic and an event topic.
            if (sequence % 2 == 0)
            {
                await session.Publish(new LoadEvent { Sequence = sequence, SentAtUtcTicks = sentAt }, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await session.SendLocal(new LoadCommand { Sequence = sequence, SentAtUtcTicks = sentAt }, cancellationToken).ConfigureAwait(false);
            }

            Tracker.MarkSent(sequence);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            Tracker.MarkSendFailed();
            Interlocked.CompareExchange(ref firstSendError, $"{ex.GetType().Name}: {ex.Message}", null);
        }
        finally
        {
            Interlocked.Decrement(ref inFlightSends);
            gate.Release();
        }
    }

    async Task<bool> Drain(CancellationToken cancellationToken)
    {
        var lastProgress = Stopwatch.StartNew();
        var lastHandled = Tracker.UniqueHandled;
        var highest = Interlocked.Read(ref highestSequence);

        while (Tracker.Outstanding(highest) > 0)
        {
            await Task.Delay(1000, cancellationToken).ConfigureAwait(false);

            var handled = Tracker.UniqueHandled;

            if (handled != lastHandled)
            {
                lastHandled = handled;
                lastProgress.Restart();
            }
            else if (lastProgress.Elapsed > TimeSpan.FromSeconds(options.StallTimeoutSeconds))
            {
                Console.WriteLine($"No progress for {options.StallTimeoutSeconds} s; giving up on draining.");
                return false;
            }
        }

        return true;
    }

    async Task Sample(CancellationToken cancellationToken)
    {
        var interval = TimeSpan.FromSeconds(5);
        var previousHandled = 0L;
        var previousSent = 0L;

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(interval, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            using var process = Process.GetCurrentProcess();
            var sent = Tracker.SentCount;
            var handled = Tracker.UniqueHandled;

            var sample = new Sample(
                Math.Round(clock.Elapsed.TotalSeconds, 1),
                phase,
                sent,
                handled,
                sent - handled,
                (sent - previousSent) / interval.TotalSeconds,
                (handled - previousHandled) / interval.TotalSeconds,
                process.WorkingSet64 / 1024 / 1024,
                GC.GetTotalMemory(false) / 1024 / 1024,
                process.Threads.Count);

            previousSent = sent;
            previousHandled = handled;
            samples.Add(sample);

            Console.WriteLine(
                $"{sample.ElapsedSeconds,7:F0}s {sample.Phase,-10} sent {sample.Sent,9:N0} ({sample.SentPerSecond,6:F0}/s) handled {sample.Handled,9:N0} ({sample.HandledPerSecond,6:F0}/s) backlog {sample.Backlog,8:N0} ws {sample.WorkingSetMb,5} MB heap {sample.GcHeapMb,5} MB threads {sample.Threads,3}");
        }
    }
}

sealed record Sample(
    double ElapsedSeconds,
    string Phase,
    long Sent,
    long Handled,
    long Backlog,
    double SentPerSecond,
    double HandledPerSecond,
    long WorkingSetMb,
    long GcHeapMb,
    int Threads);

sealed record RunResult(
    LoadTestOptions Options,
    string ResourceNamePrefix,
    TimeSpan Startup,
    int EventTypesDelivered,
    TimeSpan ProduceDuration,
    bool Drained,
    TimeSpan DrainDuration,
    TimeSpan StopDuration,
    TimeSpan Restart,
    long HighestSequence,
    string? FirstSendError,
    LogCapture Logs,
    IReadOnlyList<Sample> Samples);
