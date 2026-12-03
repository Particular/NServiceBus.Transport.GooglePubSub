namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Globalization;
using System.Threading;
using Grpc.Core;

// Corrects TimeToBeReceived expiry for drift between this machine's clock and Pub/Sub's, measured from
// the "date" response header. See docs/decisions/2026-10-30-time-to-be-received.md.
sealed class ServerClockOffset(TimeProvider timeProvider)
{
    // The date header has whole-second resolution, so an offset smaller than this cannot be told apart
    // from rounding and response latency.
    static readonly TimeSpan Precision = TimeSpan.FromSeconds(1);

    static readonly TimeSpan HalfSecond = TimeSpan.FromMilliseconds(500);

    // Ticks of (local clock - server clock); positive means the local clock is ahead.
    long offsetTicks;

    public DateTimeOffset GetCorrectedUtcNow() =>
        timeProvider.GetUtcNow() - TimeSpan.FromTicks(Interlocked.Read(ref offsetTicks));

    public void Record(Metadata responseHeaders)
    {
        if (responseHeaders.Get("date") is not { } dateHeader
            || !DateTimeOffset.TryParse(dateHeader.Value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var serverDate))
        {
            return;
        }

        // The header truncates the server's time to the second, so the midpoint of that second is the best estimate.
        var offset = timeProvider.GetUtcNow() - (serverDate + HalfSecond);
        if (offset.Duration() < Precision)
        {
            offset = TimeSpan.Zero;
        }

        Interlocked.Exchange(ref offsetTicks, offset.Ticks);
    }
}