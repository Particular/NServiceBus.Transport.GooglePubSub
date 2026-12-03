namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.Logging;

/// <summary>
/// Receives messages from one subscription over a StreamingPull connection and completes each one
/// with Acknowledge or ModifyAckDeadline.
/// </summary>
sealed partial class SubscriptionPump
{
    // Subscriptions can have an ack deadline as short as 10 s, so a message still in flight is first
    // extended at the first tick after it arrives, then again every LeaseRenewalMargin.
    static readonly TimeSpan LeaseRenewalInterval = TimeSpan.FromSeconds(5);
    static readonly TimeSpan LeaseRenewalMargin = TimeSpan.FromSeconds(30);
    static readonly TimeSpan DefaultMaxLeaseDuration = TimeSpan.FromMinutes(60);
    static readonly TimeSpan MaxReconnectBackoff = TimeSpan.FromSeconds(30);

    // Both match Google's SubscriberClient. See docs/decisions/2026-10-20-streaming-pull.md.
    static readonly TimeSpan DefaultKeepAliveInterval = TimeSpan.FromSeconds(30);
    static readonly TimeSpan KeepAliveResponseTimeout = TimeSpan.FromSeconds(15);
    const long KeepAliveProtocolVersion = 1;
    const int LeaseExtensionSeconds = 60;
    const int MaxAckIdsPerRequest = 1000;

    // A message in a delayed retry counts toward the stream's limit until its deadline expires, so the
    // limit leaves room above the concurrency limit. See docs/decisions/2026-10-15-delayed-retries-ack-deadline.md.
    const int OutstandingMessagesPerConcurrencySlot = 10;
    const long MaxOutstandingBytes = 100_000_000;

    readonly SubscriberServiceApiClient client;
    readonly SubscriptionName subscriptionName;
    readonly int maxConcurrency;
    readonly MessageProcessor processor;
    readonly ILogger logger;
    readonly TimeSpan maxLeaseDuration;
    readonly TimeSpan keepAliveInterval;
    readonly TimeSpan silenceTimeout;
    readonly TimeProvider timeProvider;
    readonly Action<string, CancellationToken>? subscriptionDeleted;
    readonly TimeSpan subscriptionNotFoundGracePeriod;
    readonly ServerClockOffset? serverClockOffset;

    // Set on the first consecutive NotFound, cleared as soon as a delivery succeeds or a different
    // failure occurs. Lets a subscription recreated under the same ID - for example by
    // infrastructure-as-code replacing it after a setting change - be picked back up instead of
    // retiring the pump the moment it is first seen as missing.
    DateTimeOffset? subscriptionNotFoundSince;

    readonly ConnectionCircuitBreaker circuitBreaker;

    // Identifies this pump's StreamingPull session to the service across reconnects. Stable for the
    // pump's lifetime; a new pump (and client ID) is created on every ChangeConcurrency/restart.
    readonly string clientId = Guid.NewGuid().ToString();

    // Owned by the receiver and shared by all its pumps, so one limit covers every subscription.
    readonly SemaphoreSlim concurrencyLimiter;
    readonly object renewalLock = new();
    readonly ConcurrentDictionary<string, Lease> leases = new(StringComparer.Ordinal);
    readonly ConcurrentDictionary<long, Task> processingTasks = new();
    readonly CancellationTokenSource pullCancellation = new();
    readonly CancellationTokenSource processingCancellation = new();
    readonly CancellationTokenSource leaseRenewalCancellation = new();
    Task? pullLoop;
    Task? leaseRenewalLoop;
    Task currentRenewal = Task.CompletedTask;
    long processingTaskSequence;

    public SubscriptionPump(SubscriberServiceApiClient client, SubscriptionName subscriptionName, int maxConcurrency, SemaphoreSlim concurrencyLimiter, MessageProcessor processor, Action<string, Exception, CancellationToken> criticalErrorAction, ILogger logger, TimeSpan? maxLeaseDuration = null, TimeSpan? criticalErrorThreshold = null, TimeSpan? keepAliveInterval = null, Action<string, CancellationToken>? subscriptionDeleted = null, TimeProvider? timeProvider = null, ServerClockOffset? serverClockOffset = null)
    {
        this.client = client;
        this.subscriptionName = subscriptionName;
        this.maxConcurrency = maxConcurrency;
        this.concurrencyLimiter = concurrencyLimiter;
        this.processor = processor;
        this.logger = logger;
        this.maxLeaseDuration = maxLeaseDuration ?? DefaultMaxLeaseDuration;
        this.keepAliveInterval = keepAliveInterval ?? DefaultKeepAliveInterval;
        this.subscriptionDeleted = subscriptionDeleted;
        this.serverClockOffset = serverClockOffset;
        silenceTimeout = this.keepAliveInterval + KeepAliveResponseTimeout;
        this.timeProvider = timeProvider ?? TimeProvider.System;
        // Shares the circuit breaker's threshold
        subscriptionNotFoundGracePeriod = criticalErrorThreshold ?? ConnectionCircuitBreaker.DefaultThreshold;
        circuitBreaker = new ConnectionCircuitBreaker(subscriptionName.SubscriptionId, criticalErrorAction, this.timeProvider, criticalErrorThreshold);
    }

    // Carries the response-metadata handler alongside the cancellation token on every Acknowledge/
    // ModifyAckDeadline call, so ServerClockOffset measures drift from calls the pump already makes
    // continuously. A null handler
    // here (no ServerClockOffset configured) behaves exactly like CallSettings.FromCancellationToken.
    // See docs/decisions/2026-10-30-time-to-be-received.md.
    CallSettings CallSettingsFor(CancellationToken cancellationToken) =>
        new(cancellationToken, null, null, null, null, null, serverClockOffset is { } offset ? offset.Record : null, null);

    public void Start()
    {
        pullLoop = Task.Run(() => PullMessages(pullCancellation.Token), CancellationToken.None);
        leaseRenewalLoop = Task.Run(() => RenewLeases(leaseRenewalCancellation.Token), CancellationToken.None);
    }

    public async Task Stop(CancellationToken cancellationToken = default)
    {
        try
        {
            await pullCancellation.CancelAsync().ConfigureAwait(false);
            if (pullLoop is not null)
            {
                await pullLoop.ConfigureAwait(false);
            }
        }
        finally
        {
            // Runs even if the pull loop faulted unexpectedly, so a connectivity failure during
            // shutdown cannot skip draining in-flight handlers or stopping lease renewal.
            using (cancellationToken.Register(() => processingCancellation.Cancel()))
            {
                await Task.WhenAll(processingTasks.Values).ConfigureAwait(false);
            }

            await leaseRenewalCancellation.CancelAsync().ConfigureAwait(false);
            if (leaseRenewalLoop is not null)
            {
                await leaseRenewalLoop.ConfigureAwait(false);
            }

            pullCancellation.Dispose();
            processingCancellation.Dispose();
            leaseRenewalCancellation.Dispose();
        }
    }

    async Task PullMessages(CancellationToken cancellationToken)
    {
        var backoff = TimeSpan.Zero;

        while (!cancellationToken.IsCancellationRequested)
        {
            using var health = new StreamHealth(silenceTimeout, timeProvider);
            Exception? failure = null;
            try
            {
                await RunStream(health, cancellationToken).ConfigureAwait(false);

                if (!health.ReceivedResponse)
                {
                    failure = new EndOfStreamException("The StreamingPull stream ended without delivering a response.");
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            // Once Stop has requested cancellation, any other exception ends the loop too - a
            // connectivity failure racing with shutdown is still a stop, not a stream failure to back off from.
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            // The subscription itself appears gone - likely another instance unsubscribed, a deployment
            // step deleted it directly, or infrastructure-as-code is replacing it after a setting change.
            // Retried for subscriptionNotFoundGracePeriod in case it comes back under the same ID; only
            // past that does the pump retire itself instead of backing off forever or arming the circuit
            // breaker. Checked before stream-health reasons, since it is a more specific classification
            // than either. subscriptionDeleted is null for the main queue's own pump, which has no such
            // benign explanation and keeps the existing behavior.
            // See docs/decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md.
            catch (Exception ex) when (IsDeletedSubscriptionFailure(ex))
            {
                // A response on this stream - even just a keepalive - proves the subscription was
                // reachable after any earlier NotFound, so a later NotFound on this same stream starts
                // the grace period over instead of carrying over a stale clock from before this
                // recovery. RunStream does not return between the two, so the shared-tail reset below,
                // which only fires between iterations, would otherwise never see the recovery.
                if (health.ReceivedResponse)
                {
                    subscriptionNotFoundSince = null;
                }

                subscriptionNotFoundSince ??= timeProvider.GetUtcNow();

                if (timeProvider.GetUtcNow() - subscriptionNotFoundSince >= subscriptionNotFoundGracePeriod)
                {
                    LogEventSubscriptionDeleted(logger, ex, subscriptionName.SubscriptionId);
                    // IsDeletedSubscriptionFailure matched, so this is never null here.
                    subscriptionDeleted!(subscriptionName.SubscriptionId, CancellationToken.None);
                    return;
                }

                failure = ex;
            }
            // Checked before ReceivedResponse, because a stream that went silent usually delivered keepalive replies first.
            catch (Exception ex) when (health.WentSilent)
            {
                failure = new TimeoutException($"The StreamingPull stream received no response for {silenceTimeout}.", ex);
            }
            catch (Exception ex) when (health.ReceivedResponse)
            {
                // Google's client resets its retry state the same way: on anything the stream
                // delivers, not on a specific close status. See docs/decisions/2026-10-20-streaming-pull.md.
                LogStreamEndedAfterBecomingHealthy(logger, ex, subscriptionName.SubscriptionId);
            }
            catch (Exception ex)
            {
                failure = ex;
            }

            // A delivery, or a failure other than a continuing NotFound streak, means the subscription is
            // not (or no longer) the problem; the next NotFound, if any, starts its grace period over.
            if (failure is null || !IsDeletedSubscription(failure))
            {
                subscriptionNotFoundSince = null;
            }

            if (failure is null)
            {
                backoff = TimeSpan.Zero;
                circuitBreaker.Reset();
                continue;
            }

            backoff = backoff == TimeSpan.Zero ? TimeSpan.FromSeconds(1) : TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, MaxReconnectBackoff.Ticks));

            if (health.WentSilent)
            {
                LogStreamWentSilent(logger, failure, subscriptionName.SubscriptionId, silenceTimeout, backoff);
            }
            else if (IsUnrecoverable(failure))
            {
                LogStreamFailedUnrecoverably(logger, failure, subscriptionName.SubscriptionId, backoff);
            }
            else
            {
                LogStreamFailed(logger, failure, subscriptionName.SubscriptionId, backoff);
            }

            // Still within the grace period for a subscription that might come back - keep retrying
            // without arming the circuit breaker, the same as a retired pump never would have.
            if (!IsDeletedSubscriptionFailure(failure))
            {
                circuitBreaker.OnFailure(failure, cancellationToken);
            }

            try
            {
                await Task.Delay(backoff, timeProvider, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
        }
    }

    // Ends when the response stream ends, fails, or goes silent; PullMessages uses the StreamHealth to
    // decide whether to back off.
    async Task RunStream(StreamHealth health, CancellationToken cancellationToken)
    {
        using var streamCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, health.SilenceToken);
        using var stream = client.StreamingPull(CallSettings.FromCancellationToken(streamCancellation.Token));

        // Completion and renewal use unary RPCs, so only this request and keepalives go on the stream; see
        // docs/decisions/2026-10-20-streaming-pull.md.
        await stream.WriteAsync(new StreamingPullRequest
        {
            SubscriptionAsSubscriptionName = subscriptionName,
            StreamAckDeadlineSeconds = LeaseExtensionSeconds,
            ClientId = clientId,
            MaxOutstandingMessages = (long)maxConcurrency * OutstandingMessagesPerConcurrencySlot,
            MaxOutstandingBytes = MaxOutstandingBytes,
            ProtocolVersion = KeepAliveProtocolVersion
        }).ConfigureAwait(false);

        health.MarkInitialRequestWritten();

        // Starts only after the initial write completes, because a gRPC stream allows one write at a time.
        using var keepAliveCancellation = CancellationTokenSource.CreateLinkedTokenSource(streamCancellation.Token);
        var keepAlive = SendKeepAlives(stream, keepAliveCancellation.Token);

        try
        {
            await foreach (var response in stream.GetResponseStream().WithCancellation(streamCancellation.Token).ConfigureAwait(false))
            {
                health.MarkResponseReceived();

                foreach (var receivedMessage in response.ReceivedMessages)
                {
                    // Tracked from receipt, so a message waiting for a concurrency slot still has its lease renewed.
                    leases[receivedMessage.AckId] = new Lease(receivedMessage.Message.MessageId, DateTimeOffset.UtcNow);
                    StartProcessing(receivedMessage);
                }
            }
        }
        finally
        {
            await keepAliveCancellation.CancelAsync().ConfigureAwait(false);
            await keepAlive.ConfigureAwait(false);
        }
    }

    // A failed write means the stream is broken, and reading the response stream reports that failure.
    async Task SendKeepAlives(SubscriberServiceApiClient.StreamingPullStream stream, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                await Task.Delay(keepAliveInterval, timeProvider, cancellationToken).ConfigureAwait(false);
                await stream.WriteAsync(new StreamingPullRequest()).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            LogKeepAliveFailed(logger, ex, subscriptionName.SubscriptionId);
        }
    }

    void StartProcessing(ReceivedMessage receivedMessage)
    {
        var processingTaskId = Interlocked.Increment(ref processingTaskSequence);
        var processingTask = WaitForSlotAndProcess(receivedMessage, pullCancellation.Token);
        processingTasks.TryAdd(processingTaskId, processingTask);
        _ = processingTask.ContinueWith(
            _ => processingTasks.TryRemove(processingTaskId, out Task? _),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    // Waits on pullCancellation, not processingCancellation, so a stop never starts OnMessage for a
    // waiting message, even while a graceful stop lets running handlers finish.
    async Task WaitForSlotAndProcess(ReceivedMessage receivedMessage, CancellationToken cancellationToken)
    {
        try
        {
            await concurrencyLimiter.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Never started: release it for redelivery rather than renewing it until in-flight handlers finish.
            await Complete(receivedMessage.AckId, ProcessingOutcome.Nack, CancellationToken.None).ConfigureAwait(false);
            return;
        }

        // CancelAsync cancels the wait on a thread-pool thread, so a slot freed after the stop started can get here first.
        if (cancellationToken.IsCancellationRequested)
        {
            concurrencyLimiter.Release();
            await Complete(receivedMessage.AckId, ProcessingOutcome.Nack, CancellationToken.None).ConfigureAwait(false);
            return;
        }

        if (leases.TryGetValue(receivedMessage.AckId, out var lease))
        {
            lease.MarkProcessingStarted(DateTimeOffset.UtcNow);
        }

        await ProcessMessage(receivedMessage, processingCancellation.Token).ConfigureAwait(false);
    }

    async Task ProcessMessage(ReceivedMessage receivedMessage, CancellationToken cancellationToken)
    {
        try
        {
            ProcessingOutcome outcome;
            try
            {
                outcome = await processor.Process(subscriptionName.SubscriptionId, receivedMessage.Message, receivedMessage.DeliveryAttempt, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (IsCancellation(ex, cancellationToken))
            {
                outcome = ProcessingOutcome.Nack;
            }
            catch (Exception ex)
            {
                // Also reached during shutdown, so that the message is always completed and Stop does not fault.
                LogProcessingFailed(logger, ex, receivedMessage.Message.MessageId, subscriptionName.SubscriptionId);
                outcome = ProcessingOutcome.Nack;
            }

            // Completion must still reach the service when the pump is stopping.
            var completed = await Complete(receivedMessage.AckId, outcome, CancellationToken.None).ConfigureAwait(false);
            if (!completed && outcome.Result == ProcessingResult.Ack)
            {
                processor.RecordFailedAcknowledgement(subscriptionName.SubscriptionId, receivedMessage.Message.MessageId);
            }
        }
        finally
        {
            leases.TryRemove(receivedMessage.AckId, out _);
            concurrencyLimiter.Release();
        }
    }

    async Task<bool> Complete(string ackId, ProcessingOutcome outcome, CancellationToken cancellationToken)
    {
        leases.TryRemove(ackId, out _);

        try
        {
            if (outcome.Result == ProcessingResult.Ack)
            {
                await client.AcknowledgeAsync(subscriptionName, [ackId], CallSettingsFor(cancellationToken)).ConfigureAwait(false);
                return true;
            }

            // The lease was removed above, so later renewals skip it. Waiting for the running renewal
            // ensures it cannot overwrite this deadline.
            Task runningRenewal;
            lock (renewalLock)
            {
                runningRenewal = currentRenewal;
            }

            await runningRenewal.ConfigureAwait(false);
            await client.ModifyAckDeadlineAsync(subscriptionName, [ackId], outcome.AckDeadlineSeconds, CallSettingsFor(cancellationToken)).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            LogCompletionFailed(logger, ex, outcome.Result, outcome.AckDeadlineSeconds, subscriptionName.SubscriptionId);
            return false;
        }
    }

    async Task RenewLeases(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(LeaseRenewalInterval);

        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                Task renewal;
                lock (renewalLock)
                {
                    renewal = RenewDueLeases(DueAckIds(), cancellationToken);
                    currentRenewal = renewal;
                }

                await renewal.ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    List<string> DueAckIds()
    {
        var now = DateTimeOffset.UtcNow;
        var dueAckIds = new List<string>();

        foreach (var (ackId, lease) in leases)
        {
            // The cap limits handler time, so a message waiting for a slot is renewed until it starts.
            if (lease.ProcessingStartedAt is { } processingStartedAt && now - processingStartedAt >= maxLeaseDuration)
            {
                if (!lease.RenewalCapLogged)
                {
                    lease.RenewalCapLogged = true;
                    LogLeaseRenewalCapReached(logger, lease.MessageId, maxLeaseDuration, subscriptionName.SubscriptionId);
                }

                continue;
            }

            if (lease.RenewAt <= now)
            {
                dueAckIds.Add(ackId);
            }
        }

        return dueAckIds;
    }

    // Never throws, because completions await the running renewal before setting a deadline.
    async Task RenewDueLeases(List<string> dueAckIds, CancellationToken cancellationToken)
    {
        var now = DateTimeOffset.UtcNow;

        foreach (var batch in dueAckIds.Chunk(MaxAckIdsPerRequest))
        {
            try
            {
                await client.ModifyAckDeadlineAsync(subscriptionName, batch, LeaseExtensionSeconds, CallSettingsFor(cancellationToken)).ConfigureAwait(false);
            }
            catch (Exception ex) when (IsCancellation(ex, cancellationToken))
            {
                return;
            }
            catch (Exception ex)
            {
                LogLeaseRenewalFailed(logger, ex, batch.Length, subscriptionName.SubscriptionId);
                continue;
            }

            foreach (var ackId in batch)
            {
                if (leases.TryGetValue(ackId, out var lease))
                {
                    lease.RenewAt = now + LeaseRenewalMargin;
                }
            }
        }
    }

    static bool IsCancellation(Exception exception, CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested && exception is OperationCanceledException or RpcException { StatusCode: StatusCode.Cancelled };

    // These statuses mean retrying the same subscription will not succeed on its own
    static bool IsUnrecoverable(Exception exception) =>
        exception is RpcException { StatusCode: StatusCode.NotFound or StatusCode.PermissionDenied or StatusCode.FailedPrecondition };

    // Unlike PermissionDenied/FailedPrecondition, NotFound specifically means the subscription object
    // itself is gone. See docs/decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md.
    static bool IsDeletedSubscription(Exception exception) =>
        exception is RpcException { StatusCode: StatusCode.NotFound };

    // NotFound only gets the grace-period treatment when there is somewhere to report it:
    // subscriptionDeleted is null for the main queue's own pump, which has no such benign
    // explanation and keeps treating NotFound as unrecoverable.
    bool IsDeletedSubscriptionFailure(Exception failure) =>
        subscriptionDeleted is not null && IsDeletedSubscription(failure);

    // A stream counts as healthy only once it delivers a response, a keepalive reply included; time
    // alone does not count. A stream that then delivers nothing for silenceTimeout is treated as dead.
    // See docs/decisions/2026-10-20-streaming-pull.md.
    sealed class StreamHealth(TimeSpan silenceTimeout, TimeProvider timeProvider) : IDisposable
    {
        readonly CancellationTokenSource silence = new(Timeout.InfiniteTimeSpan, timeProvider);

        public bool ReceivedResponse { get; private set; }

        public CancellationToken SilenceToken => silence.Token;

        public bool WentSilent => silence.IsCancellationRequested;

        // Starts the silence timeout only once the connection is up, so time spent connecting does not count.
        public void MarkInitialRequestWritten() => silence.CancelAfter(silenceTimeout);

        public void MarkResponseReceived()
        {
            ReceivedResponse = true;
            silence.CancelAfter(silenceTimeout);
        }

        public void Dispose() => silence.Dispose();
    }

    // Arms on the first failed attempt, including one that went silent; Reset disarms it. Raises the
    // critical error at most once per outage, once armed for Threshold without a healthy stream.
    sealed class ConnectionCircuitBreaker(string subscriptionId, Action<string, Exception, CancellationToken> criticalErrorAction, TimeProvider timeProvider, TimeSpan? threshold = null)
    {
        // Deliberately chosen, not measured against a specific incident: long enough that a brief
        // reconnect storm does not raise a critical error, short enough that a subscription that is
        // never coming back - deleted, missing permission - is not silently invisible for long.
        internal static readonly TimeSpan DefaultThreshold = TimeSpan.FromMinutes(2);

        readonly TimeSpan threshold = threshold ?? DefaultThreshold;
        DateTimeOffset? unhealthySince;
        bool criticalErrorRaised;

        public void Reset()
        {
            unhealthySince = null;
            criticalErrorRaised = false;
        }

        public void OnFailure(Exception exception, CancellationToken cancellationToken = default)
        {
            var now = timeProvider.GetUtcNow();
            unhealthySince ??= now;

            if (criticalErrorRaised || now - unhealthySince < threshold)
            {
                return;
            }

            criticalErrorRaised = true;
            criticalErrorAction($"The StreamingPull connection to subscription '{subscriptionId}' has not recovered for {threshold}.", exception, cancellationToken);
        }
    }

    sealed class Lease(string messageId, DateTimeOffset receivedAt)
    {
        // Written by the processing task and read by the renewal loop; zero until processing starts.
        long processingStartedAtTicks;

        public string MessageId { get; } = messageId;

        public DateTimeOffset RenewAt { get; set; } = receivedAt;

        public bool RenewalCapLogged { get; set; }

        public DateTimeOffset? ProcessingStartedAt => Volatile.Read(ref processingStartedAtTicks) is var ticks and not 0 ? new DateTimeOffset(ticks, TimeSpan.Zero) : null;

        public void MarkProcessingStarted(DateTimeOffset startedAt) => Volatile.Write(ref processingStartedAtTicks, startedAt.UtcTicks);
    }

    [LoggerMessage(LogLevel.Warning, "The StreamingPull connection to subscription '{SubscriptionId}' failed. Reconnecting in {Backoff}.")]
    static partial void LogStreamFailed(ILogger logger, Exception exception, string subscriptionId, TimeSpan backoff);

    [LoggerMessage(LogLevel.Error, "The StreamingPull connection to subscription '{SubscriptionId}' failed with a status that will not recover on its own. Reconnecting in {Backoff}.")]
    static partial void LogStreamFailedUnrecoverably(ILogger logger, Exception exception, string subscriptionId, TimeSpan backoff);

    [LoggerMessage(LogLevel.Warning, "The StreamingPull connection to subscription '{SubscriptionId}' received no response for {SilenceTimeout} and was closed. Reconnecting in {Backoff}.")]
    static partial void LogStreamWentSilent(ILogger logger, Exception exception, string subscriptionId, TimeSpan silenceTimeout, TimeSpan backoff);

    [LoggerMessage(LogLevel.Debug, "Sending a keepalive on the StreamingPull connection to subscription '{SubscriptionId}' failed.")]
    static partial void LogKeepAliveFailed(ILogger logger, Exception exception, string subscriptionId);

    [LoggerMessage(LogLevel.Information, "The StreamingPull connection to subscription '{SubscriptionId}' ended after becoming healthy, most likely Pub/Sub's periodic close. Reconnecting.")]
    static partial void LogStreamEndedAfterBecomingHealthy(ILogger logger, Exception exception, string subscriptionId);

    [LoggerMessage(LogLevel.Warning, "Subscription '{SubscriptionId}' no longer exists. The receiver has stopped pumping it.")]
    static partial void LogEventSubscriptionDeleted(ILogger logger, Exception exception, string subscriptionId);

    [LoggerMessage(LogLevel.Error, "Processing message '{MessageId}' from subscription '{SubscriptionId}' failed unexpectedly. The message will be redelivered.")]
    static partial void LogProcessingFailed(ILogger logger, Exception exception, string messageId, string subscriptionId);

    [LoggerMessage(LogLevel.Warning, "Completing a message with {Result} (ack deadline {AckDeadlineSeconds} s) on subscription '{SubscriptionId}' failed. The message will be redelivered when its current ack deadline expires.")]
    static partial void LogCompletionFailed(ILogger logger, Exception exception, ProcessingResult result, int ackDeadlineSeconds, string subscriptionId);

    [LoggerMessage(LogLevel.Warning, "Extending the ack deadline of {Count} in-flight messages on subscription '{SubscriptionId}' failed. They may be redelivered while still being processed.")]
    static partial void LogLeaseRenewalFailed(ILogger logger, Exception exception, int count, string subscriptionId);

    [LoggerMessage(LogLevel.Warning, "Stopped extending the ack deadline of message '{MessageId}' on subscription '{SubscriptionId}' because it reached the {MaxLeaseDuration} renewal cap. It may be redelivered while still being processed.")]
    static partial void LogLeaseRenewalCapReached(ILogger logger, string messageId, TimeSpan maxLeaseDuration, string subscriptionId);
}