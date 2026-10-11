namespace NServiceBus.Transport.GooglePubSub.AcceptanceTests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Api.Gax.Grpc;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NServiceBus;
using NUnit.Framework;

/// <summary>
/// Acceptance tests that start a real NServiceBus endpoint against the Pub/Sub emulator
/// and verify each DI configuration pattern from the GCP generic-host documentation:
///
///   1. <c>IConfiguration.Bind</c> — standard appsettings.json-driven setup.
///   2. <c>AddGrpcNetClientAdapter()</c> — routes gRPC channel logs through the host's <c>ILoggerFactory</c>.
///   3. <c>AddGrpcNetClientAdapter(sp, opts => ...)</c> — same, with custom channel options.
///   4. Logging integration — confirms gRPC entries actually appear in the host's logging pipeline.
///
/// Requires the Pub/Sub emulator. Tests are skipped automatically when
/// <c>PUBSUB_EMULATOR_HOST</c> is not set.
/// </summary>
[TestFixture]
public class DiConfigurationTests
{
    static readonly string? EmulatorHost = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
    static readonly string ProjectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT") ?? "test-project";

    [SetUp]
    public void RequireEmulator() =>
        Assume.That(EmulatorHost, Is.Not.Null.And.Not.Empty,
            "PUBSUB_EMULATOR_HOST is not set — skipping emulator-dependent acceptance tests.");

    [Test]
    public async Task IConfiguration_Bind_Should_send_and_receive()
    {
        var received = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var appBuilder = Host.CreateApplicationBuilder();
        appBuilder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["GooglePubSub:ProjectId"] = ProjectId
        });

        var transport = new GooglePubSubTransport();
        appBuilder.Configuration.GetSection("GooglePubSub").Bind(transport);

        appBuilder.Services.AddSingleton(received);
        var endpointConfig = BuildEndpointConfig("AcceptanceTests.ConfigBind", transport);
        appBuilder.Services.AddNServiceBusEndpoint(endpointConfig);

        await RunAndVerify(appBuilder, received, CancellationToken.None).ConfigureAwait(false);
    }

    [Test]
    public async Task AddGrpcNetClientAdapter_Should_send_and_receive()
    {
        var received = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var appBuilder = Host.CreateApplicationBuilder();

        // The transport wires ServiceProvider automatically when no adapter is registered, so
        // AddGrpcNetClientAdapter() is not required for logging. Register it explicitly only
        // when custom GrpcChannelOptions are needed (e.g. interceptors, message size limits).
        appBuilder.Services.AddGrpcNetClientAdapter();

        appBuilder.Services.AddSingleton(received);
        var transport = new GooglePubSubTransport { ProjectId = ProjectId };
        var endpointConfig = BuildEndpointConfig("AcceptanceTests.GrpcNetAdapter", transport);
        appBuilder.Services.AddNServiceBusEndpoint(endpointConfig);

        await RunAndVerify(appBuilder, received, CancellationToken.None).ConfigureAwait(false);
    }

    [Test]
    public async Task AddGrpcNetClientAdapterWithOptions_Should_send_and_receive()
    {
        var received = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var appBuilder = Host.CreateApplicationBuilder();

        // Variant with explicit channel options — e.g. message size limits or interceptors.
        appBuilder.Services.AddGrpcNetClientAdapter((_, opts) =>
            opts.MaxReceiveMessageSize = 16 * 1024 * 1024);

        appBuilder.Services.AddSingleton(received);
        var transport = new GooglePubSubTransport { ProjectId = ProjectId };
        var endpointConfig = BuildEndpointConfig("AcceptanceTests.GrpcNetAdapterOpts", transport);
        appBuilder.Services.AddNServiceBusEndpoint(endpointConfig);

        await RunAndVerify(appBuilder, received, CancellationToken.None).ConfigureAwait(false);
    }

    [Test]
    public async Task AddGrpcNetClientAdapter_WiresGrpcLogsIntoHostLogger()
    {
        var received = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var logCapture = new CapturingLoggerProvider();

        var appBuilder = Host.CreateApplicationBuilder();

        // gRPC logs at Debug/Trace by default; lower the minimum so entries are not suppressed.
        appBuilder.Logging.AddProvider(logCapture);
        appBuilder.Logging.AddFilter("Grpc", LogLevel.Debug);

        // When the user registers an adapter, the factory defers to it. When none is registered
        // the factory wires ServiceProvider into the default adapter automatically, so Grpc.*
        // logs always flow through the host's ILoggerFactory.
        appBuilder.Services.AddGrpcNetClientAdapter();

        appBuilder.Services.AddSingleton(received);
        var transport = new GooglePubSubTransport { ProjectId = ProjectId };
        var endpointConfig = BuildEndpointConfig("AcceptanceTests.GrpcLogging", transport);
        appBuilder.Services.AddNServiceBusEndpoint(endpointConfig);

        await RunAndVerify(appBuilder, received, CancellationToken.None).ConfigureAwait(false);

        Assert.That(logCapture.Entries, Has.Some.Matches<LogEntry>(e =>
            e.Category.StartsWith("Grpc.", StringComparison.Ordinal)),
            "gRPC log entries should flow through the host's ILoggerFactory when AddGrpcNetClientAdapter() is used.");
    }

    static EndpointConfiguration BuildEndpointConfig(string endpointName, GooglePubSubTransport transport)
    {
        var config = new EndpointConfiguration(endpointName);
        config.UseTransport(transport);
        config.EnableInstallers();
        config.SendFailedMessagesTo("error");
        return config;
    }

    static async Task RunAndVerify(HostApplicationBuilder appBuilder, TaskCompletionSource<bool> received,
        CancellationToken cancellationToken)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(30));

        var host = appBuilder.Build();
        await host.StartAsync(cts.Token).ConfigureAwait(false);
        try
        {
            var session = host.Services.GetRequiredService<IMessageSession>();
            await session.SendLocal(new PingMessage(), cts.Token).ConfigureAwait(false);
            await received.Task.WaitAsync(cts.Token).ConfigureAwait(false);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }

        Assert.That(received.Task.IsCompletedSuccessfully, Is.True);
    }

    sealed class CapturingLoggerProvider : ILoggerProvider
    {
        public ConcurrentBag<LogEntry> Entries { get; } = [];

        public ILogger CreateLogger(string categoryName) =>
            new CapturingLogger(categoryName, Entries);

        public void Dispose() { }

        sealed class CapturingLogger(string category, ConcurrentBag<LogEntry> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Add(new LogEntry(category, logLevel, formatter(state, exception)));
        }
    }

    [Test]
    public async Task GrpcLogging_WorksWithoutAddGrpcNetClientAdapter()
    {
        var received = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var logCapture = new CapturingLoggerProvider();

        var appBuilder = Host.CreateApplicationBuilder();
        appBuilder.Logging.AddProvider(logCapture);
        appBuilder.Logging.AddFilter("Grpc", LogLevel.Debug);

        // No AddGrpcNetClientAdapter() call — the transport should auto-wire ServiceProvider
        // into the default GrpcNetClientAdapter so logging works without explicit registration.
        appBuilder.Services.AddSingleton(received);
        var transport = new GooglePubSubTransport { ProjectId = ProjectId };
        appBuilder.Services.AddNServiceBusEndpoint(BuildEndpointConfig("AcceptanceTests.GrpcLoggingAutoWire", transport));

        await RunAndVerify(appBuilder, received, CancellationToken.None).ConfigureAwait(false);

        Assert.That(logCapture.Entries, Has.Some.Matches<LogEntry>(e =>
            e.Category.StartsWith("Grpc.", StringComparison.Ordinal)),
            "gRPC log entries should flow through the host's ILoggerFactory even without AddGrpcNetClientAdapter().");
    }

    record LogEntry(string Category, LogLevel Level, string Message);
}
