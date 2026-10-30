namespace NServiceBus.TransportTests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

// Pub/Sub rejects a publish whose attributes exceed its limits, together with every message in the same batch. See docs/message-headers.md.
public class When_sending_headers_exceeding_attribute_limits : NServiceBusTransportTest
{
    const string OverflowHeadersLengthAttribute = "NServiceBus.Transport.GooglePubSub.OverflowHeadersLength";

    [SetUp]
    public void IgnoreOnEmulator()
    {
        if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST")))
        {
            Assert.Ignore("The Pub/Sub emulator does not enforce attribute limits, so these tests would pass without the overflow.");
        }
    }

    [Test]
    public async Task Should_receive_value_above_the_limit()
    {
        var headers = new Dictionary<string, string> { ["LargeHeader"] = new string('a', 1025) };

        var received = await SendAndReceive(headers, TestTimeoutCancellationToken);

        AssertReceived(received, headers);
    }

    [Test]
    public async Task Should_receive_name_above_the_limit()
    {
        var headers = new Dictionary<string, string> { [new string('k', 257)] = "value" };

        var received = await SendAndReceive(headers, TestTimeoutCancellationToken);

        AssertReceived(received, headers);
    }

    [Test]
    public async Task Should_receive_more_headers_than_the_attribute_limit()
    {
        var headers = Enumerable.Range(0, 150).ToDictionary(i => $"Header{i}", i => i.ToString());

        var received = await SendAndReceive(headers, TestTimeoutCancellationToken);

        AssertReceived(received, headers);
    }

    [Test]
    public async Task Should_receive_a_valid_message_sent_in_the_same_batch()
    {
        var validHeaders = new Dictionary<string, string> { ["Kind"] = "valid" };
        var oversizedHeaders = new Dictionary<string, string> { ["Kind"] = "oversized", ["LargeHeader"] = new string('a', 1025) };
        var receivedByKind = new ConcurrentDictionary<string, Dictionary<string, string>>();
        var bothReceived = CreateTaskCompletionSource();

        await StartPump(
            (context, _) =>
            {
                receivedByKind[context.Headers["Kind"]] = context.Headers;
                if (receivedByKind.Count == 2)
                {
                    bothReceived.TrySetResult();
                }
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        // Started without awaiting, so both messages reach the same PublisherClient within its batching delay.
        var validSend = SendMessage(InputQueueName, validHeaders);
        var oversizedSend = SendMessage(InputQueueName, oversizedHeaders);
        await Task.WhenAll(validSend, oversizedSend);

        await bothReceived.Task;

        AssertReceived(receivedByKind["valid"], validHeaders);
        AssertReceived(receivedByKind["oversized"], oversizedHeaders);
    }

    async Task<Dictionary<string, string>> SendAndReceive(Dictionary<string, string> headers, CancellationToken cancellationToken)
    {
        var headersReceived = CreateTaskCompletionSource<Dictionary<string, string>>();

        await StartPump(
            (context, _) =>
            {
                headersReceived.TrySetResult(context.Headers);
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly,
            cancellationToken: cancellationToken);

        await SendMessage(InputQueueName, headers, cancellationToken: cancellationToken);

        return await headersReceived.Task;
    }

    static void AssertReceived(Dictionary<string, string> received, Dictionary<string, string> sent) =>
        Assert.Multiple(() =>
        {
            foreach (var header in sent)
            {
                Assert.That(received, Does.ContainKey(header.Key).WithValue(header.Value));
            }

            Assert.That(received, Does.Not.ContainKey(OverflowHeadersLengthAttribute));
        });
}
