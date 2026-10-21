// Runs one instance of an endpoint whose handler always fails, with the default recoverability
// policy, to record delivery_attempt next to the counts core sees. Requires the measurement log
// line in SubscriptionPump on the spike branch. See ../DeliveryAttempt/README.md.
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NServiceBus;
using Transport.GooglePubSub;

var instance = args[0];
var duration = TimeSpan.FromSeconds(int.Parse(args[1]));
var sendCount = args.Length > 2 ? int.Parse(args[2]) : 0;
var endpointName = Environment.GetEnvironmentVariable("SPIKE_ENDPOINT") ?? throw new InvalidOperationException("Set SPIKE_ENDPOINT.");

var builder = Host.CreateApplicationBuilder();
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss.fff ";
    o.UseUtcTimestamp = true;
});
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Logging.AddFilter("Transport.GooglePubSub", LogLevel.Information);
builder.Logging.AddFilter("Spike", LogLevel.Information);

var configuration = new EndpointConfiguration(endpointName);
configuration.UseTransport(new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = Environment.GetEnvironmentVariable("SPIKE_PROJECT") }));
configuration.UseSerialization<SystemJsonSerializer>();
configuration.EnableInstallers();
configuration.SendFailedMessagesTo(endpointName + "-error");
configuration.AssemblyScanner().Disable = true;
configuration.AddHandler<FailingHandler>();
configuration.Recoverability().CustomPolicy((config, errorContext) =>
{
    var action = DefaultRecoverabilityPolicy.Invoke(config, errorContext);
    var detail = action is DelayedRetry delayed ? $"DelayedRetry {delayed.Delay.TotalSeconds} s" : action.GetType().Name;
    Spike.Log.Policy(errorContext.NativeMessageId, errorContext.ImmediateProcessingFailures, errorContext.DelayedDeliveriesPerformed, detail, instance);
    return action;
});

builder.Services.AddNServiceBusEndpoint(configuration);
var host = builder.Build();
Spike.Log.Logger = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Spike");
await host.StartAsync();

if (sendCount > 0)
{
    var session = host.Services.GetRequiredService<IMessageSession>();
    for (var i = 0; i < sendCount; i++)
    {
        await session.SendLocal(new FailingMessage());
    }
}

await Task.Delay(duration);
await host.StopAsync();

public sealed class FailingMessage : ICommand;

public sealed class FailingHandler : IHandleMessages<FailingMessage>
{
    public Task Handle(FailingMessage message, IMessageHandlerContext context) => throw new InvalidOperationException("Spike handler always fails");
}

namespace Spike
{
    static partial class Log
    {
        public static ILogger Logger { get; set; } = Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;

        public static void Policy(string nativeMessageId, int immediate, int delayed, string action, string instance) =>
            LogPolicy(Logger, nativeMessageId, immediate, delayed, action, instance);

        [LoggerMessage(LogLevel.Information, "SPIKE policy: message '{NativeMessageId}' ImmediateProcessingFailures {Immediate} DelayedDeliveriesPerformed {Delayed} action {Action} instance {Instance}")]
        static partial void LogPolicy(ILogger logger, string nativeMessageId, int immediate, int delayed, string action, string instance);
    }
}