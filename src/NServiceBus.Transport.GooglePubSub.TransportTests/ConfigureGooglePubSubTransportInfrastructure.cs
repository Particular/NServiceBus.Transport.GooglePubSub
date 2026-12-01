using System;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using NServiceBus;
using NServiceBus.Transport;
using NServiceBus.TransportTests;
using Transport.GooglePubSub;

public class ConfigureGooglePubSubTransportInfrastructure : IConfigureTransportInfrastructure
{
    public static readonly string ProjectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT");
    public static readonly string Prefix = Environment.GetEnvironmentVariable("PUBSUB_TEST_PREFIX") ?? "";

    public string GetInputQueueName(string testName, TransportTransactionMode transactionMode) =>
        $"{Prefix}{testName}{transactionMode}";

    public string GetErrorQueueName(string testName, TransportTransactionMode transactionMode) =>
        $"{Prefix}{testName}{transactionMode}.error";

    public TransportDefinition CreateTransportDefinition()
    {
        if (string.IsNullOrEmpty(ProjectId))
        {
            throw new InvalidOperationException("envvar GOOGLE_CLOUD_PROJECT not set");
        }

        // Opts in to PUBSUB_EMULATOR_HOST, since a local/CI run may point these tests at the emulator.
        // ResourceNamePrefix keeps a declared event's default topic (events.{full type name}, the
        // same for every test) apart from other runs/jobs sharing the project - every queue address
        // already carries Prefix itself, and ResourceNamePrefixer.Apply is a no-op when it already does.
        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = ProjectId, ResourceNamePrefix = Prefix, EmulatorDetection = EmulatorDetection.EmulatorOrProduction });

        return transport;
    }

    public async Task<TransportInfrastructure> Configure(TransportDefinition transportDefinition, HostSettings hostSettings, QueueAddress inputQueueName, string errorQueueName, CancellationToken cancellationToken = default)
    {
        var transportInfrastructure = await transportDefinition.Initialize(
            hostSettings,
            [
                new ReceiveSettings(inputQueueName.ToString(), inputQueueName, true, false, errorQueueName)
            ],
            [],
            cancellationToken);

        return transportInfrastructure;
    }

    public Task Cleanup(CancellationToken cancellationToken = default) => Task.CompletedTask;
}