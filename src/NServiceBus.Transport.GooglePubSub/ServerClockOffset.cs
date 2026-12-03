namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Globalization;
using System.Threading;
using Grpc.Core;

// Corrects TimeToBeReceived expiry comparisons for a receiving machine's clock that has drifted from
// Pub/Sub's. Measured from the "date" response header on whichever Acknowledge/ModifyAckDeadline call
// last completed. See docs/decisions/2026-10-30-time-to-be-received.md.
sealed class ServerClockOffset(TimeProvider timeProvider)
{
    // Ticks of (local clock - server clock) from the most recent measurement; positive means the
    // local clock is ahead. Zero, meaning no correction, until the first measurement completes.
    long offsetTicks;

    public DateTimeOffset GetCorrectedUtcNow() =>
        timeProvider.GetUtcNow() - TimeSpan.FromTicks(Interlocked.Read(ref offsetTicks));

    // A response-metadata handler for CallSettings. Does nothing if the response has no parseable
    // date header - the Pub/Sub emulator does not send one, and nor would an older service revision.
    public void Record(Metadata responseHeaders)
    {
        if (responseHeaders.Get("date") is not { } dateHeader
            || !DateTimeOffset.TryParse(dateHeader.Value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var serverNow))
        {
            return;
        }

        Interlocked.Exchange(ref offsetTicks, (timeProvider.GetUtcNow() - serverNow).Ticks);
    }
}
