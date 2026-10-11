namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using NServiceBus.Transport;

sealed class GooglePubSubTransportInfrastructure : TransportInfrastructure
{
    readonly GooglePubSubTransport transport;
    readonly HostSettings hostSettings;
    readonly string projectId;
    readonly string[] receiveAddresses;
    readonly string[] errorQueueAddresses;
    readonly string[] sendingAddresses;
    readonly GooglePubSubMessageDispatcher dispatcher;

    public GooglePubSubTransportInfrastructure(GooglePubSubTransport transport, string projectId, HostSettings hostSettings, ReceiveSettings[] receiverSettings, string[] sendingAddresses)
    {
        this.transport = transport;
        this.projectId = projectId;
        this.hostSettings = hostSettings;
        this.sendingAddresses = sendingAddresses;

        var factory = new PubSubClientFactory(
            transport,
            hostSettings.SupportsDependencyInjection ? hostSettings.ServiceProvider : null);

        dispatcher = new GooglePubSubMessageDispatcher(projectId, transport.Topology, factory, transport.ThrowOnMissingTopicWhenPublishing);
        Dispatcher = dispatcher;

        var receiverMap = new Dictionary<string, IMessageReceiver>();
        foreach (var receiveSetting in receiverSettings)
        {
            var receiveAddress = ToTransportAddress(receiveSetting.ReceiveAddress);
            receiverMap[receiveSetting.Id] = new GooglePubSubMessageReceiver(
                receiveSetting.Id,
                receiveAddress,
                projectId,
                hostSettings.CriticalErrorAction,
                receiveSetting.UsePublishSubscribe,
                transport.Topology,
                hostSettings.SetupInfrastructure,
                factory);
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

        var factory = new PubSubClientFactory(
            transport,
            hostSettings.SupportsDependencyInjection ? hostSettings.ServiceProvider : null);

        var publisherAdmin = await factory.CreatePublisherAdminAsync(cancellationToken).ConfigureAwait(false);
        var subscriberAdmin = await factory.CreateSubscriberAdminAsync(cancellationToken).ConfigureAwait(false);

        // This endpoint's own input queue(s): topic + subscription (topic id == subscription id for queues).
        foreach (var address in receiveAddresses)
        {
            await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, projectId, address, cancellationToken).ConfigureAwait(false);
            await PubSubInstaller.CreateSubscriptionIfMissing(subscriberAdmin, projectId, address, address, cancellationToken).ConfigureAwait(false);
        }

        // The error queue(s): topic + subscription, so failed messages aren't silently dropped.
        foreach (var address in errorQueueAddresses)
        {
            await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, projectId, address, cancellationToken).ConfigureAwait(false);
            await PubSubInstaller.CreateSubscriptionIfMissing(subscriberAdmin, projectId, address, address, cancellationToken).ConfigureAwait(false);
        }

        // Destinations this endpoint sends to but doesn't own: only the topic.
        // The owning endpoint is responsible for creating its own subscription.
        // This is to avoid a send erroring, but the message will still get lost if there is no subscription on the other end.
        foreach (var address in sendingAddresses.Except(receiveAddresses, StringComparer.Ordinal))
        {
            await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, projectId, address, cancellationToken).ConfigureAwait(false);
        }
    }

    public override async Task Shutdown(CancellationToken cancellationToken = default)
    {
        var tasks = Receivers.Values
            .Select(r => r.StopReceive(cancellationToken))
            .Append(dispatcher.ShutdownAsync(cancellationToken));

        await Task.WhenAll(tasks).ConfigureAwait(false);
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