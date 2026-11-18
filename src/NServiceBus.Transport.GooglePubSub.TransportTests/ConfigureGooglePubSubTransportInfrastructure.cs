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

        // The regional endpoint measurably speeds up topic/subscription provisioning compared to the
        // global default. See docs/decisions/2026-10-15-shared-service-endpoint.md.
        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = ProjectId, ServiceEndpoint = "us-central1-pubsub.googleapis.com" });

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