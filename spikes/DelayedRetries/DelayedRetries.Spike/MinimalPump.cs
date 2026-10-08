namespace DelayedRetries.Spike;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;

/// <summary>
/// A bare-minimum Pub/Sub message pump used across all strategy spikes.
/// Uses the low-level <see cref="SubscriberServiceApiClient"/> so individual strategies
/// can control ack deadlines per message — something the high-level SubscriberClient
/// does not expose.
/// </summary>
public sealed class MinimalPump : IAsyncDisposable
{
    readonly string projectId;
    readonly string subscriptionId;
    readonly IDelayedRetryStrategy strategy;
    readonly int maxImmediateRetries;
    readonly int maxDelayedRetries;
    readonly TimeSpan delayedRetryDelay;

    SubscriberServiceApiClient? client;
    Task? pumpTask;
    CancellationTokenSource? cts;

    // In-memory failure counters — same approach as the SQL Server transport today.
    // Strategy A (no copy) redelivers the same MessageId, so both counters live here.
    // Strategy B/D/E publish a copy; the pump reads the counts back from headers on the new MessageId.
    readonly Dictionary<string, int> immediateFailures = new(StringComparer.Ordinal);
    readonly Dictionary<string, int> delayedRetryCountById = new(StringComparer.Ordinal);

    public MinimalPump(
        string projectId,
        string subscriptionId,
        IDelayedRetryStrategy strategy,
        int maxImmediateRetries = 3,
        int maxDelayedRetries = 3,
        TimeSpan delayedRetryDelay = default)
    {
        this.projectId = projectId;
        this.subscriptionId = subscriptionId;
        this.strategy = strategy;
        this.maxImmediateRetries = maxImmediateRetries;
        this.maxDelayedRetries = maxDelayedRetries;
        this.delayedRetryDelay = delayedRetryDelay == default ? TimeSpan.FromSeconds(10) : delayedRetryDelay;
    }

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        client = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        cts = new CancellationTokenSource();
        pumpTask = PumpLoopAsync(cts.Token);
    }

    public async Task StopAsync()
    {
        if (cts is not null)
        {
            await cts.CancelAsync().ConfigureAwait(false);
        }

        if (pumpTask is not null)
        {
            try
            {
                await pumpTask.ConfigureAwait(false);
            }
            catch { /* best-effort shutdown */ }
        }
    }

    async Task PumpLoopAsync(CancellationToken ct)
    {
        var subscriptionName = SubscriptionName.FromProjectSubscription(projectId, subscriptionId);

        while (!ct.IsCancellationRequested)
        {
            PullResponse response;
            try
            {
                response = await client!.PullAsync(
                    subscriptionName,
                    maxMessages: 10,
                    callSettings: Google.Api.Gax.Grpc.CallSettings.FromCancellationToken(ct))
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch
            {
                await Task.Delay(1000, ct).ConfigureAwait(false);
                continue;
            }

            foreach (var received in response.ReceivedMessages)
            {
                await HandleAsync(received, subscriptionName, ct).ConfigureAwait(false);
            }

            if (response.ReceivedMessages.Count == 0)
            {
                await Task.Delay(250, ct).ConfigureAwait(false);
            }
        }
    }

    async Task HandleAsync(ReceivedMessage received, SubscriptionName subscriptionName, CancellationToken ct)
    {
        var msg = received.Message;
        var ackId = received.AckId;
        var headers = new Dictionary<string, string>(msg.Attributes.Count, StringComparer.Ordinal);
        foreach (var kv in msg.Attributes)
        {
            headers[kv.Key] = kv.Value;
        }

        // --- Immediate retry accounting ---
        // For Strategy A (no copy): the same MessageId comes back on redelivery, so the in-memory
        // counter persists. For Strategy B/D/E (copy with new MessageId): the header carries the count.
        if (headers.TryGetValue(RetryHeaders.ImmediateRetries, out var irStr) &&
            int.TryParse(irStr, out var immediateRetryCount))
        {
            // Header takes precedence (strategies that write a copy).
        }
        else
        {
            immediateFailures.TryGetValue(msg.MessageId, out immediateRetryCount);
        }

        // --- Delayed retry accounting ---
        // Header wins for strategies that publish a copy (B/D/E); fall back to in-memory for Strategy A.
        if (!headers.TryGetValue(RetryHeaders.DelayedRetries, out var drStr) ||
            !int.TryParse(drStr, out var delayedRetries))
        {
            delayedRetryCountById.TryGetValue(msg.MessageId, out delayedRetries);
        }

        try
        {
            await strategy.HandleMessage(msg, headers, ct).ConfigureAwait(false);

            // Success: ack and clear counters.
            immediateFailures.Remove(msg.MessageId);
            delayedRetryCountById.Remove(msg.MessageId);
            await AckAsync(subscriptionName, ackId, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { /* shutting down */ }
        catch (Grpc.Core.RpcException rpc) when
            (rpc.StatusCode == Grpc.Core.StatusCode.Cancelled && ct.IsCancellationRequested)
        { /* RPC cancelled during shutdown — treat same as OperationCanceledException */ }
        catch (Exception ex)
        {
            immediateRetryCount++;
            immediateFailures[msg.MessageId] = immediateRetryCount;

            if (immediateRetryCount <= maxImmediateRetries)
            {
                // Immediate retry: nack so the message is redelivered quickly.
                await NackAsync(subscriptionName, ackId, ct).ConfigureAwait(false);
                return;
            }

            if (delayedRetries < maxDelayedRetries)
            {
                // Delayed retry: delegate to the strategy, which decides how.
                immediateFailures.Remove(msg.MessageId);
                var newDelayedCount = delayedRetries + 1;
                delayedRetryCountById[msg.MessageId] = newDelayedCount;
                var delay = TimeSpan.FromTicks(delayedRetryDelay.Ticks * newDelayedCount);
                await strategy.ScheduleDelayedRetry(
                    client!, subscriptionName, received, headers, delay, newDelayedCount, ex, ct)
                    .ConfigureAwait(false);
                return;
            }

            // Move to error: send to error topic, ack original.
            immediateFailures.Remove(msg.MessageId);
            delayedRetryCountById.Remove(msg.MessageId);
            await strategy.MoveToError(client!, subscriptionName, received, headers, ex, ct).ConfigureAwait(false);
        }
    }

    async Task AckAsync(SubscriptionName sub, string ackId, CancellationToken ct) =>
        await client!.AcknowledgeAsync(sub, [ackId], ct).ConfigureAwait(false);

    async Task NackAsync(SubscriptionName sub, string ackId, CancellationToken ct) =>
        await client!.ModifyAckDeadlineAsync(sub, [ackId], 0, ct).ConfigureAwait(false);

    public async ValueTask DisposeAsync()
    {
        await StopAsync().ConfigureAwait(false);
        cts?.Dispose();
    }
}

/// <summary>
/// Builds a <see cref="PubsubMessage"/> with the supplied body and attributes,
/// stamping the original-publish-time header.
/// </summary>
public static class MessageFactory
{
    public static PubsubMessage Create(
        ReadOnlySpan<byte> body,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        var msg = new PubsubMessage
        {
            Data = ByteString.CopyFrom(body),
            Attributes =
            {
                [RetryHeaders.OriginalPublishTime] = DateTimeOffset.UtcNow.ToString("O")
            }
        };

        if (headers is not null)
        {
            foreach (var kv in headers)
            {
                msg.Attributes[kv.Key] = kv.Value;
            }
        }

        return msg;
    }
}