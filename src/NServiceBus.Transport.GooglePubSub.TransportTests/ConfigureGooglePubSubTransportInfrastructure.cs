using System;
using System.Threading;
using System.Threading.Tasks;
using NServiceBus;
using NServiceBus.Transport;
using NServiceBus.TransportTests;
using Transport.GooglePubSub;

public class ConfigureGooglePubSubTransportInfrastructure : IConfigureTransportInfrastructure
{
    public static readonly string ProjectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT");
    public static readonly string Credentials = Environment.GetEnvironmentVariable("GOOGLE_APPLICATION_CREDENTIALS");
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

        if (string.IsNullOrEmpty(Credentials))
        {
            throw new InvalidOperationException("envvar GOOGLE_APPLICATION_CREDENTIALS not set");
        }

        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = ProjectId });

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