using System.Collections.Concurrent;
using System.Threading.Channels;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;

/// <summary>
/// Receives over StreamingPull with the same initial request as the transport's SubscriptionPump:
/// subscription, StreamAckDeadlineSeconds, a ClientId that stays the same across reconnects, and
/// MaxOutstandingMessages. Completion uses the unary Acknowledge and ModifyAckDeadline RPCs.
/// </summary>
sealed class StreamReceiver(SubscriberServiceApiClient client, SubscriptionName subscription, int maxOutstanding = 10, int streamAckDeadlineSeconds = 60)
{
    readonly string clientId = Guid.NewGuid().ToString();
    readonly Channel<Delivery> deliveries = Channel.CreateUnbounded<Delivery>();
    CancellationTokenSource? streamCancellation;
    Task? readLoop;
    int streamNumber;

    public SubscriptionName Subscription => subscription;

    public int StreamNumber => streamNumber;

    /// <summary>When and how each stream ended, other than by <see cref="Close"/>.</summary>
    public ConcurrentQueue<(int Stream, DateTimeOffset At, string How)> StreamEnds { get; } = new();

    /// <summary>Opens a stream. With <paramref name="reconnect"/>, reopens it after Google's periodic close or a failure.</summary>
    public void Open(bool reconnect = false)
    {
        streamCancellation = new CancellationTokenSource();
        var token = streamCancellation.Token;
        readLoop = Task.Run(async () =>
        {
            do
            {
                try
                {
                    await RunStream(token);
                    StreamEnds.Enqueue((streamNumber, DateTimeOffset.UtcNow, "clean end"));
                }
                catch (Exception ex) when (token.IsCancellationRequested && ex is OperationCanceledException or RpcException { StatusCode: StatusCode.Cancelled })
                {
                    return;
                }
                catch (RpcException ex)
                {
                    StreamEnds.Enqueue((streamNumber, DateTimeOffset.UtcNow, ex.StatusCode.ToString()));
                    if (!reconnect)
                    {
                        return;
                    }

                    await Task.Delay(1000, token);
                }
            }
            while (reconnect && !token.IsCancellationRequested);
        }, CancellationToken.None);
    }

    async Task RunStream(CancellationToken token)
    {
        var number = Interlocked.Increment(ref streamNumber);
        using var stream = client.StreamingPull(CallSettings.FromCancellationToken(token));
        await stream.WriteAsync(new StreamingPullRequest
        {
            SubscriptionAsSubscriptionName = subscription,
            StreamAckDeadlineSeconds = streamAckDeadlineSeconds,
            ClientId = clientId,
            MaxOutstandingMessages = maxOutstanding
        });

        await foreach (var response in stream.GetResponseStream().WithCancellation(token))
        {
            foreach (var message in response.ReceivedMessages)
            {
                await deliveries.Writer.WriteAsync(new Delivery(message, DateTimeOffset.UtcNow, number), token);
            }
        }
    }

    /// <summary>Cancels the stream, as the pump does on Stop. Deliveries already read stay readable.</summary>
    public async Task Close()
    {
        if (streamCancellation is null)
        {
            return;
        }

        await streamCancellation.CancelAsync();
        if (readLoop is not null)
        {
            try
            {
                await readLoop;
            }
            catch (OperationCanceledException)
            {
            }
        }

        streamCancellation.Dispose();
        streamCancellation = null;
    }

    public async Task<Delivery?> Next(TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        try
        {
            return await deliveries.Reader.ReadAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            return null;
        }
    }

    public ChannelReader<Delivery> Reader => deliveries.Reader;

    public Task Ack(string ackId) => client.AcknowledgeAsync(subscription, [ackId]);

    public Task ModifyAckDeadline(string ackId, int seconds) => client.ModifyAckDeadlineAsync(subscription, [ackId], seconds);

    public Task Nack(string ackId) => ModifyAckDeadline(ackId, 0);
}

sealed record Delivery(ReceivedMessage Message, DateTimeOffset ReceivedAt, int StreamNumber)
{
    public int Attempt => Message.DeliveryAttempt;

    public string MessageId => Message.Message.MessageId;

    public string AckId => Message.AckId;
}