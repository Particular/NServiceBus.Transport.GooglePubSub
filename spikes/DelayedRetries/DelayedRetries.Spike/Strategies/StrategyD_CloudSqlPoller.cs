namespace DelayedRetries.Spike.Strategies;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Npgsql;

/// <summary>
/// Strategy D: delay a retry by writing the message to a Postgres table with a due_at timestamp,
/// then polling with FOR UPDATE SKIP LOCKED to publish it when due.
///
/// This mirrors the SqlServer transport's delayed-message table and poller pattern.
///
/// Schema (created by EnsureSchemaAsync):
///   CREATE TABLE delayed_messages (
///     id            UUID DEFAULT gen_random_uuid() PRIMARY KEY,
///     destination   TEXT NOT NULL,
///     due_at        TIMESTAMPTZ NOT NULL,
///     attributes    JSONB NOT NULL,
///     body          BYTEA NOT NULL
///   );
///   CREATE INDEX ON delayed_messages (due_at);
///
/// Trade-offs:
/// + Unlimited delay (retention is Postgres storage, not Pub/Sub 7-day limit).
/// + Headers updated atomically with the insert.
/// + Full header fidelity — same pattern as SqlServer transport.
/// - Extra infrastructure: Postgres is required.
/// - Poller interval adds delivery jitter (≤ poll interval).
/// - Two competing pollers need FOR UPDATE SKIP LOCKED to avoid double-publish.
/// </summary>
public sealed class StrategyD_CloudSqlPoller : IDelayedRetryStrategy, IAsyncDisposable
{
    readonly Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler;
    readonly string projectId;
    readonly string errorTopicId;
    readonly string connectionString;

    Task? pollerTask;
    CancellationTokenSource? pollerCts;

    public StrategyD_CloudSqlPoller(
        string projectId,
        string errorTopicId,
        string connectionString,
        Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler)
    {
        this.projectId = projectId;
        this.errorTopicId = errorTopicId;
        this.connectionString = connectionString;
        this.handler = handler;
    }

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS delayed_messages (
                id          UUID DEFAULT gen_random_uuid() PRIMARY KEY,
                destination TEXT NOT NULL,
                due_at      TIMESTAMPTZ NOT NULL,
                attributes  JSONB NOT NULL,
                body        BYTEA NOT NULL
            );
            CREATE INDEX IF NOT EXISTS delayed_messages_due_at ON delayed_messages (due_at);
            """;
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    public void StartPoller(TimeSpan pollInterval = default)
    {
        var interval = pollInterval == default ? TimeSpan.FromSeconds(1) : pollInterval;
        pollerCts = new CancellationTokenSource();
        pollerTask = PollLoopAsync(interval, pollerCts.Token);
    }

    public Task HandleMessage(
        PubsubMessage message,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken) =>
        handler(message, headers, cancellationToken);

    public async Task ScheduleDelayedRetry(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        TimeSpan delay,
        int newDelayedRetryCount,
        Exception exception,
        CancellationToken cancellationToken)
    {
        var dueAt = DateTimeOffset.UtcNow.Add(delay);

        // Update the retry headers on the copy before storing.
        var updatedAttributes = new Dictionary<string, string>(received.Message.Attributes.Count + 2);
        foreach (var kv in received.Message.Attributes)
        {
            updatedAttributes[kv.Key] = kv.Value;
        }
        updatedAttributes[RetryHeaders.DelayedRetries] = newDelayedRetryCount.ToString();
        if (!updatedAttributes.ContainsKey(RetryHeaders.DelayedRetriesTimestamp))
        {
            updatedAttributes[RetryHeaders.DelayedRetriesTimestamp] = DateTimeOffset.UtcNow.ToString("O");
        }

        var attributesJson = JsonSerializer.Serialize(updatedAttributes);
        var body = received.Message.Data.ToByteArray();

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO delayed_messages (destination, due_at, attributes, body)
            VALUES ($1, $2, $3::jsonb, $4)
            """;
        cmd.Parameters.AddWithValue(subscriptionName.SubscriptionId);    // use the input topic ID here in production
        cmd.Parameters.AddWithValue(dueAt.UtcDateTime);
        cmd.Parameters.AddWithValue(attributesJson);
        cmd.Parameters.AddWithValue(body);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        // Ack the original — the DB row is the durable record now.
        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);

        Console.WriteLine(
            $"[StrategyD] Delayed retry {newDelayedRetryCount} stored in Postgres, due at {dueAt:O}.");
    }

    public async Task MoveToError(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        Exception exception,
        CancellationToken cancellationToken)
    {
        var errorMsg = new PubsubMessage { Data = received.Message.Data };
        foreach (var kv in received.Message.Attributes)
        {
            errorMsg.Attributes[kv.Key] = kv.Value;
        }
        errorMsg.Attributes["NServiceBus.FailedQ"] = subscriptionName.SubscriptionId;

        var publisher = await new PublisherClientBuilder
        {
            TopicName = TopicName.FromProjectTopic(projectId, errorTopicId),
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        await publisher.PublishAsync(errorMsg).ConfigureAwait(false);
        await publisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);
    }

    async Task PollLoopAsync(TimeSpan interval, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await PublishDueMessagesAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"[StrategyD Poller] Error: {ex.Message}");
            }

            await Task.Delay(interval, ct).ConfigureAwait(false);
        }
    }

    async Task PublishDueMessagesAsync(CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);

        // FOR UPDATE SKIP LOCKED ensures two competing pollers don't double-publish.
        const string fetchSql = """
            DELETE FROM delayed_messages
            WHERE id IN (
                SELECT id FROM delayed_messages
                WHERE due_at <= NOW()
                ORDER BY due_at
                LIMIT 10
                FOR UPDATE SKIP LOCKED
            )
            RETURNING destination, attributes, body
            """;

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = fetchSql;

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var destination = reader.GetString(0);
            var attributesJson = reader.GetString(1);
            var body = (byte[])reader.GetValue(2);

            var attributes = JsonSerializer.Deserialize<Dictionary<string, string>>(attributesJson)
                             ?? new Dictionary<string, string>();

            var msg = new PubsubMessage { Data = ByteString.CopyFrom(body) };
            foreach (var kv in attributes)
            {
                msg.Attributes[kv.Key] = kv.Value;
            }

            var publisher = await new PublisherClientBuilder
            {
                TopicName = TopicName.FromProjectTopic(projectId, destination),
                EmulatorDetection = EmulatorDetection.EmulatorOrProduction
            }.BuildAsync(ct).ConfigureAwait(false);

            await publisher.PublishAsync(msg).ConfigureAwait(false);
            await publisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            Console.WriteLine($"[StrategyD Poller] Published due message to '{destination}'.");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (pollerCts is not null)
        {
            await pollerCts.CancelAsync().ConfigureAwait(false);
        }

        if (pollerTask is not null)
        {
            try { await pollerTask.ConfigureAwait(false); }
            catch (OperationCanceledException) { }
        }

        pollerCts?.Dispose();
    }
}