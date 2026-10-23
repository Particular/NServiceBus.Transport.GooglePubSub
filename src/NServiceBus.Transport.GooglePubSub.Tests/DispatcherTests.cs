namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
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

    [Test]
    public void BuildPubsubMessage_SkipsNullHeaderValues()
    {
        // Simulates a header a pipeline behavior cleared to null (e.g. NServiceBus.MessageId in
        // When_message_has_no_id_header.cs) - MapField's indexer throws ArgumentNullException for a
        // null value, unlike an empty string, which Pub/Sub accepts but silently drops on delivery.
        // Headers is typed Dictionary<string, string>, but a pipeline behavior can still store a null
        // at runtime (as When_message_has_no_id_header.cs does) - the null-forgiving operator reflects that.
        var headers = new Dictionary<string, string> { ["present"] = "value", ["cleared"] = null! };
        var operation = new UnicastTransportOperation(new OutgoingMessage("message-id", headers, ReadOnlyMemory<byte>.Empty), "destination", new DispatchProperties());

        var message = GooglePubSubMessageDispatcher.BuildPubsubMessage(operation);

        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes["present"], Is.EqualTo("value"));
            Assert.That(message.Attributes.ContainsKey("cleared"), Is.False);
        });
    }
    
    [TestCase(0)]
    [TestCase(1200)]
    [TestCase(600_000)]
    [TestCase(600_001)]
    [TestCase(601_000)]
    public async Task SatelliteRetry_CapturesDelayAndHeaders(int delayMilliseconds)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var transaction = RecoveringTransaction();
        var delay = TimeSpan.FromMilliseconds(delayMilliseconds);
        var message = RetryCopy();
        message.Headers[Headers.StartNewTrace] = bool.TrueString;
        message.Headers["custom"] = "original";

        await dispatcher.Dispatch(RetryOperations(message, delay), transaction).ConfigureAwait(false);

        var pending = transaction.Get<PendingDelayedRetry>();
        Assert.Multiple(() =>
        {
            Assert.That(pending.Delay, Is.EqualTo(delay));
            Assert.That(pending.RetryHeaders[Headers.DelayedRetries], Is.EqualTo("1"));
            Assert.That(pending.RetryHeaders[Headers.DelayedRetriesTimestamp], Is.EqualTo(message.Headers[Headers.DelayedRetriesTimestamp]));
            Assert.That(pending.RetryHeaders[Headers.StartNewTrace], Is.EqualTo(bool.TrueString));
            Assert.That(pending.RetryHeaders, Is.EquivalentTo(message.Headers));
        });
    }

    [TestCase("unmarked")]
    [TestCase("destination")]
    [TestCase("message-id")]
    [TestCase("missing-count")]
    [TestCase("invalid-count")]
    [TestCase("wrong-attempt")]
    [TestCase("scheduled-send")]
    public async Task DelayedSend_NotMatchingRecoveringMessage_StillThrows(string mismatch)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var transaction = RecoveringTransaction();
        var message = RetryCopy();
        var destination = "input";
        var properties = new DispatchProperties { DelayDeliveryWith = new DelayDeliveryWith(TimeSpan.FromSeconds(5)) };

        switch (mismatch)
        {
            case "unmarked":
                transaction.Remove<RecoveringMessage>();
                break;
            case "destination":
                destination = "another-input";
                break;
            case "message-id":
                message = new OutgoingMessage("another-message", message.Headers, message.Body);
                break;
            case "missing-count":
                message.Headers.Remove(Headers.DelayedRetries);
                break;
            case "invalid-count":
                message.Headers[Headers.DelayedRetries] = "invalid";
                break;
            case "wrong-attempt":
                message.Headers[Headers.DelayedRetries] = "2";
                break;
            case "scheduled-send":
                properties.DoNotDeliverBefore = new DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1));
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(mismatch), mismatch, "Unknown mismatch");
        }

        var operation = new TransportOperation(message, new UnicastAddressTag(destination), properties);
        var exception = await Assert.ThrowsAsync<NotSupportedException>(() => dispatcher.Dispatch(new TransportOperations(operation), transaction)).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception!.Message, Is.EqualTo(ExpectedDelayedDeliveryMessage(message.MessageId)));
            Assert.That(transaction.TryGet(out PendingDelayedRetry? _), Is.False);
        });
    }

    [Test]
    public async Task ApplyResourceNamePrefix_NoPrefixConfigured_ReturnsDestinationUnchanged()
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);

        Assert.That(dispatcher.ApplyResourceNamePrefix("destination"), Is.EqualTo("destination"));
    }

    [Test]
    public async Task ApplyResourceNamePrefix_DestinationWithoutPrefix_PrependsPrefix()
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None, resourceNamePrefix: "dev-").ConfigureAwait(false);

        Assert.That(dispatcher.ApplyResourceNamePrefix("destination"), Is.EqualTo("dev-destination"));
    }

    [Test]
    public async Task ApplyResourceNamePrefix_DestinationAlreadyHasPrefix_IsIdempotent()
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None, resourceNamePrefix: "dev-").ConfigureAwait(false);

        // Covers a destination core resolved via ToTransportAddress (already prefixed) reaching Send
        // a second time, and SetDestination/OverridePublicReturnAddress/ForwardCurrentMessageTo/
        // AuditProcessedMessagesTo(string) built from an already-prefixed literal address.
        Assert.That(dispatcher.ApplyResourceNamePrefix("dev-destination"), Is.EqualTo("dev-destination"));
    }

    [Test]
    public async Task SatelliteRetry_MissingTimestamp_FailsWithoutScheduling()
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var transaction = RecoveringTransaction();
        var message = RetryCopy();
        message.Headers.Remove(Headers.DelayedRetriesTimestamp);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.Dispatch(
            RetryOperations(message, TimeSpan.FromSeconds(5)), transaction)).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception!.Message, Does.Contain("NServiceBus.Retries.Timestamp"));
            Assert.That(transaction.TryGet(out PendingDelayedRetry? _), Is.False);
        });
    }

    static TransportTransaction RecoveringTransaction()
    {
        var transaction = new TransportTransaction();
        transaction.Set(new RecoveringMessage("input", "message-id", 1));
        return transaction;
    }

    static OutgoingMessage RetryCopy() => new("message-id", new()
    {
        [Headers.DelayedRetries] = "1",
        [Headers.DelayedRetriesTimestamp] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.UtcNow)
    }, ReadOnlyMemory<byte>.Empty);

    static TransportOperations RetryOperations(OutgoingMessage message, TimeSpan delay) => new(new TransportOperation(
        message, new UnicastAddressTag("input"), new DispatchProperties { DelayDeliveryWith = new DelayDeliveryWith(delay) }));

    internal static string ExpectedDelayedDeliveryMessage(string messageId) =>
        $"The Google Pub/Sub transport does not support delayed delivery yet, which includes saga timeouts. Remove the requested delay for message '{messageId}'.";

    static DispatchProperties[] DelayedDispatchProperties() =>
    [
        new() { DelayDeliveryWith = new DelayDeliveryWith(TimeSpan.FromSeconds(5)) },
        new() { DoNotDeliverBefore = new DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1)) }
    ];

    // The delay check runs before any Pub/Sub client is created, so no service is needed.
    static async Task<GooglePubSubMessageDispatcher> CreateDispatcher(CancellationToken cancellationToken, string? resourceNamePrefix = null)
    {
        var settings = await new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project", ResourceNamePrefix = resourceNamePrefix }).CreateSettings(cancellationToken).ConfigureAwait(false);
        return new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), new PubSubClientFactory(settings, null), NullLogger<GooglePubSubMessageDispatcher>.Instance);
    }

    sealed class SomeEvent : IEvent;
}