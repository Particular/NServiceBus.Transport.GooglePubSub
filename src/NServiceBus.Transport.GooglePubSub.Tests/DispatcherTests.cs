namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.DelayedDelivery;
using NServiceBus.Routing;
using NUnit.Framework;

[TestFixture]
public class DispatcherTests
{
    [TestCaseSource(nameof(DelayedDispatchProperties))]
    public async Task Send_WithDelay_Throws(DispatchProperties dispatchProperties)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var operation = new TransportOperation(new OutgoingMessage("message-id", [], ReadOnlyMemory<byte>.Empty), new UnicastAddressTag("destination"), dispatchProperties);

        var exception = await Assert.ThrowsAsync<NotSupportedException>(() => dispatcher.Dispatch(new TransportOperations(operation), new TransportTransaction())).ConfigureAwait(false);

        Assert.That(exception!.Message, Is.EqualTo(ExpectedDelayedDeliveryMessage("message-id")));
    }

    [TestCaseSource(nameof(DelayedDispatchProperties))]
    public async Task Publish_WithDelay_Throws(DispatchProperties dispatchProperties)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var operation = new TransportOperation(new OutgoingMessage("message-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(SomeEvent)), dispatchProperties);

        var exception = await Assert.ThrowsAsync<NotSupportedException>(() => dispatcher.Dispatch(new TransportOperations(operation), new TransportTransaction())).ConfigureAwait(false);

        Assert.That(exception!.Message, Is.EqualTo(ExpectedDelayedDeliveryMessage("message-id")));
    }

    internal static string ExpectedDelayedDeliveryMessage(string messageId) =>
        $"The Google Pub/Sub transport does not support delayed delivery yet, which includes saga timeouts. Remove the requested delay for message '{messageId}'.";

    static DispatchProperties[] DelayedDispatchProperties() =>
    [
        new() { DelayDeliveryWith = new DelayDeliveryWith(TimeSpan.FromSeconds(5)) },
        new() { DoNotDeliverBefore = new DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1)) }
    ];

    // The delay check runs before any Pub/Sub client is created, so no service is needed.
    static async Task<GooglePubSubMessageDispatcher> CreateDispatcher(CancellationToken cancellationToken)
    {
        var settings = await new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project" }).CreateSettings(cancellationToken).ConfigureAwait(false);
        return new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), new PubSubClientFactory(settings, null), NullLogger<GooglePubSubMessageDispatcher>.Instance);
    }

    sealed class SomeEvent : IEvent;
}