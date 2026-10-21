namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.Transport;

sealed class GooglePubSubTransportInfrastructure : TransportInfrastructure
{
    readonly HostSettings hostSettings;
    readonly GooglePubSubTransportSettings settings;
    readonly string[] receiveAddresses;
    readonly string[] errorQueueAddresses;
    readonly string[] sendingAddresses;
    readonly GooglePubSubMessageDispatcher dispatcher;
    readonly PubSubClientFactory factory;

    public GooglePubSubTransportInfrastructure(GooglePubSubTransportSettings settings, PubSubEventTopology topology, HostSettings hostSettings, ReceiveSettings[] receiverSettings, string[] sendingAddresses)
    {
        this.settings = settings;
        this.hostSettings = hostSettings;
        this.sendingAddresses = sendingAddresses;

        var serviceProvider = hostSettings.SupportsDependencyInjection ? hostSettings.ServiceProvider : null;
        factory = new PubSubClientFactory(settings, serviceProvider);

        // Raw-mode hosts may provide no service provider or one without logging. See docs/logging.md.
        var loggerFactory = serviceProvider?.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance;

        dispatcher = new GooglePubSubMessageDispatcher(settings, topology, factory, loggerFactory.CreateLogger<GooglePubSubMessageDispatcher>());
        Dispatcher = dispatcher;

        var receiverLogger = loggerFactory.CreateLogger<GooglePubSubMessageReceiver>();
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
                dispatcher);
        }

        Receivers = receiverMap;

        receiveAddresses = receiverSettings.Select(r => ToTransportAddress(r.ReceiveAddress)).ToArray();
        errorQueueAddresses = receiverSettings.Select(r => r.ErrorQueue).Distinct(StringComparer.Ordinal).ToArray();
    }

    /// <summary>
    /// Creates the topics and subscriptions this endpoint needs. Only runs when the host asked for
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

        // This endpoint's own input queue(s): topic + subscription (topic id == subscription id for queues).
        foreach (var address in receiveAddresses)
        {
            await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, settings.ProjectId, address, cancellationToken).ConfigureAwait(false);
            await PubSubInstaller.CreateSubscriptionIfMissing(subscriberAdmin, settings.ProjectId, address, address, cancellationToken).ConfigureAwait(false);
        }

        // The error queue(s): topic + subscription, so failed messages aren't silently dropped.
        foreach (var address in errorQueueAddresses)
        {
            await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, settings.ProjectId, address, cancellationToken).ConfigureAwait(false);
            await PubSubInstaller.CreateSubscriptionIfMissing(subscriberAdmin, settings.ProjectId, address, address, cancellationToken).ConfigureAwait(false);
        }

        // Destinations this endpoint sends to but doesn't own: only the topic.
        // The owning endpoint is responsible for creating its own subscription.
        // This is to avoid a send erroring, but the message will still get lost if there is no subscription on the other end.
        foreach (var address in sendingAddresses.Except(receiveAddresses, StringComparer.Ordinal))
        {
            await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, settings.ProjectId, address, cancellationToken).ConfigureAwait(false);
        }
    }

    public override async Task Shutdown(CancellationToken cancellationToken = default)
    {
        // Receivers must finish draining in-flight message processing - which may still call
        // Dispatch - before the dispatcher shuts its publishers down. Running these concurrently
        // would let PublisherClient.ShutdownAsync race an in-flight PublishAsync call on the same
        // client, which throws InvalidOperationException("Publisher already shutdown, cannot use")
        // instead of letting that message's dispatch complete.
        await Task.WhenAll(Receivers.Values.Select(r => r.StopReceive(cancellationToken))).ConfigureAwait(false);
        await dispatcher.ShutdownAsync(cancellationToken).ConfigureAwait(false);
        await factory.ShutdownAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override string ToTransportAddress(QueueAddress address)
    {
        ArgumentNullException.ThrowIfNull(address);

        // Pub/Sub topic/subscription IDs: start with a letter, then letters, digits,
        // '-', '_', '.', '~', '+' or '%', 3-255 characters.
        var sb = new StringBuilder();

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
}