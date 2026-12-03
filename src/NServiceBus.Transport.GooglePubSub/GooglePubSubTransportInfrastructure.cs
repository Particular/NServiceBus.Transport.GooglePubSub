namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.Transport;

sealed partial class GooglePubSubTransportInfrastructure : TransportInfrastructure
{
    readonly HostSettings hostSettings;
    readonly GooglePubSubTransportSettings settings;
    readonly string[] receiveAddresses;
    readonly GooglePubSubMessageDispatcher dispatcher;
    readonly PubSubClientFactory factory;

    // Internal get access is for the prefix-application tests; InstallAsync is the only other reader.
    internal string[] ErrorQueueAddresses { get; }

    internal string[] SendingAddresses { get; }

    internal IReadOnlyCollection<string> DeclaredEventTopics { get; }

    public GooglePubSubTransportInfrastructure(GooglePubSubTransportSettings settings, PubSubEventTopology topology, HostSettings hostSettings, ReceiveSettings[] receiverSettings, string[] sendingAddresses)
    {
        this.settings = settings;
        this.hostSettings = hostSettings;

        SendingAddresses = sendingAddresses.Select(address => ResourceNamePrefixer.Apply(settings.ResourceNamePrefix, address)).ToArray();

        // Resolved and validated with installers disabled too, so an invalid topic ID fails at startup.
        DeclaredEventTopics = topology.GetDeclaredPublishTopics();

        var serviceProvider = hostSettings.SupportsDependencyInjection ? hostSettings.ServiceProvider : null;
        factory = new PubSubClientFactory(settings, serviceProvider);

        // Raw-mode hosts may provide no service provider or one without logging. See docs/logging.md.
        var loggerFactory = serviceProvider?.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance;

        // Under EmulatorOrProduction, a stray PUBSUB_EMULATOR_HOST silently sends every call to an
        // unauthenticated, unencrypted endpoint, so it warns. EmulatorOnly cannot switch silently.
        if (settings.EmulatorDetection is EmulatorDetection.EmulatorOnly or EmulatorDetection.EmulatorOrProduction
            && Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST") is { Length: > 0 } emulatorHost)
        {
            var logger = loggerFactory.CreateLogger<GooglePubSubTransportInfrastructure>();
            if (settings.EmulatorDetection == EmulatorDetection.EmulatorOnly)
            {
                LogUsingEmulator(logger, emulatorHost);
            }
            else
            {
                LogUsingEmulatorFromEnvironment(logger, emulatorHost);
            }
        }

        dispatcher = new GooglePubSubMessageDispatcher(settings, topology, factory, hostSettings.SetupInfrastructure, loggerFactory.CreateLogger<GooglePubSubMessageDispatcher>());
        Dispatcher = dispatcher;

        var receiverLogger = loggerFactory.CreateLogger<GooglePubSubMessageReceiver>();

        // Raw-mode hosts have no core settings and no default recoverability policy.
        var defaultPolicyRetries = receiverSettings.Length > 0 && hostSettings.CoreSettings is { } coreSettings
            ? DefaultPolicyRetries.FromSettings(coreSettings)
            : null;

        var receiverMap = new Dictionary<string, IMessageReceiver>();
        foreach (var receiveSetting in receiverSettings)
        {
            var receiveAddress = ToTransportAddress(receiveSetting.ReceiveAddress);
            receiverMap[receiveSetting.Id] = new GooglePubSubMessageReceiver(
                receiveSetting.Id,
                receiveAddress,
                settings,
                hostSettings.CriticalErrorAction,
                receiveSetting.UsePublishSubscribe,
                topology,
                hostSettings.SetupInfrastructure,
                factory,
                receiverLogger,
                receiveSetting.ErrorQueue,
                dispatcher,
                defaultPolicyRetries);
        }

        Receivers = receiverMap;

        receiveAddresses = receiverSettings.Select(r => ToTransportAddress(r.ReceiveAddress)).ToArray();
        ErrorQueueAddresses = receiverSettings.Select(r => ResourceNamePrefixer.Apply(settings.ResourceNamePrefix, r.ErrorQueue)).Distinct(StringComparer.Ordinal).ToArray();
    }

    /// <summary>
    /// Creates the topics and subscriptions this endpoint needs, and the topics of declared and mapped
    /// published event types. Only runs when the host asked for
    /// infrastructure to be set up (<c>EndpointConfiguration.EnableInstallers()</c>).
    /// </summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        if (!hostSettings.SetupInfrastructure)
        {
            return;
        }

        var publisherAdmin = await factory.GetPublisherAdminAsync(cancellationToken).ConfigureAwait(false);
        var subscriberAdmin = await factory.GetSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);

        // A queue is a topic plus a subscription with the same ID. Pub/Sub discards messages
        // published to a topic without subscriptions, so a queue never gets only its topic.
        var addresses = receiveAddresses.Concat(ErrorQueueAddresses).Concat(SendingAddresses).Distinct(StringComparer.Ordinal);
        var queues = addresses.Select(address => CreateQueue(publisherAdmin, subscriberAdmin, address, cancellationToken));
        var eventTopics = DeclaredEventTopics.Select(topicId => PubSubAdmin.EnsureTopicExists(publisherAdmin, settings.ProjectId, topicId, cancellationToken));
        await ProvisionQueues(queues.Concat(eventTopics), cancellationToken).ConfigureAwait(false);
    }

    // await Task.WhenAll(tasks) only re-throws the first faulted task's exception. When several
    // addresses fail for different reasons at once, surface all of them instead of hiding all but one.
    internal static async Task ProvisionQueues(IEnumerable<Task> tasks, CancellationToken cancellationToken = default)
    {
        var whenAll = Task.WhenAll(tasks);

        try
        {
            await whenAll.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch when (whenAll.Exception is { InnerExceptions.Count: > 1 } allFailures)
        {
            throw allFailures;
        }
    }

    async Task CreateQueue(PublisherServiceApiClient publisherAdmin, SubscriberServiceApiClient subscriberAdmin, string address, CancellationToken cancellationToken)
    {
        await PubSubAdmin.CreateTopicIfMissing(publisherAdmin, settings.ProjectId, address, cancellationToken).ConfigureAwait(false);
        await PubSubAdmin.CreateSubscriptionIfMissing(subscriberAdmin, settings.ProjectId, address, address, cancellationToken).ConfigureAwait(false);
    }

    public override async Task Shutdown(CancellationToken cancellationToken = default)
    {
        // Receivers must finish draining in-flight message processing - which may still call
        // Dispatch - before the dispatcher shuts its publishers down. Running these concurrently
        // would let PublisherClient.ShutdownAsync race an in-flight PublishAsync call on the same
        // client, which throws InvalidOperationException("Publisher already shutdown, cannot use")
        // instead of letting that message's dispatch complete.
        //
        // Each step runs in its own finally so one step failing - most likely a receiver during a
        // Pub/Sub outage, exactly when restarts happen - does not skip the ones after it.
        try
        {
            await Task.WhenAll(Receivers.Values.Select(r => r.StopReceive(cancellationToken))).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                await dispatcher.ShutdownAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await factory.ShutdownAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public override string ToTransportAddress(QueueAddress address)
    {
        ArgumentNullException.ThrowIfNull(address);

        // Pub/Sub topic/subscription IDs: start with a letter, then letters, digits,
        // '-', '_', '.', '~', '+' or '%', 3-255 characters.
        var sb = new StringBuilder(settings.ResourceNamePrefix);

        if (address.Qualifier is { Length: > 0 } qualifier)
        {
            sb.Append(qualifier).Append('.');
        }

        sb.Append(address.BaseAddress);

        if (address.Discriminator is { Length: > 0 } discriminator)
        {
            sb.Append('-').Append(discriminator);
        }

        var transportAddress = sb.ToString();
        PubSubResourceName.Validate(transportAddress);
        return transportAddress;
    }

    [LoggerMessage(LogLevel.Information, "This endpoint is connecting to the Pub/Sub emulator at '{EmulatorHost}'.")]
    static partial void LogUsingEmulator(ILogger logger, string emulatorHost);

    [LoggerMessage(LogLevel.Warning, "PUBSUB_EMULATOR_HOST is set to '{EmulatorHost}'. This endpoint is connecting to the Pub/Sub emulator, not the real service. Set EmulatorDetection to EmulatorOnly when this is intended.")]
    static partial void LogUsingEmulatorFromEnvironment(ILogger logger, string emulatorHost);
}