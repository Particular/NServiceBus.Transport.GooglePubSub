namespace NServiceBus.Transport.GooglePubSub.LoadTests;

/// <summary>
/// Records, by sequence number, which messages were sent and how often each was handled.
/// </summary>
sealed class Tracker(long capacity, int failurePercent)
{
    readonly byte[] sent = new byte[capacity];
    readonly int[] handled = new int[capacity];
    readonly int[] attempts = new int[capacity];
    readonly float[] latencyMs = new float[capacity];
    long sentCount;
    long sendFailures;
    long uniqueHandled;
    long totalHandled;
    long injectedFailures;

    public long Capacity => capacity;
    public long SentCount => Interlocked.Read(ref sentCount);
    public long SendFailures => Interlocked.Read(ref sendFailures);
    public long UniqueHandled => Interlocked.Read(ref uniqueHandled);
    public long TotalHandled => Interlocked.Read(ref totalHandled);
    public long InjectedFailures => Interlocked.Read(ref injectedFailures);

    public void MarkSent(long sequence)
    {
        sent[sequence] = 1;
        Interlocked.Increment(ref sentCount);
    }

    public void MarkSendFailed() => Interlocked.Increment(ref sendFailures);

    bool IsFailureCandidate(long sequence) => failurePercent > 0 && sequence % 100 < failurePercent;

    public void Handle(long sequence, long sentAtUtcTicks)
    {
        // Fails only the first attempt, so every injected failure must recover through a delayed retry.
        if (IsFailureCandidate(sequence) && Interlocked.Increment(ref attempts[sequence]) == 1)
        {
            Interlocked.Increment(ref injectedFailures);
            throw new InvalidOperationException($"Injected failure for message {sequence}.");
        }

        Interlocked.Increment(ref totalHandled);

        if (Interlocked.Increment(ref handled[sequence]) == 1)
        {
            Interlocked.Increment(ref uniqueHandled);

            // Excludes failure candidates, whose retry delay would dominate the percentiles.
            if (!IsFailureCandidate(sequence))
            {
                latencyMs[sequence] = (float)TimeSpan.FromTicks(DateTime.UtcNow.Ticks - sentAtUtcTicks).TotalMilliseconds;
            }
        }
    }

    public long Outstanding(long highestSequence)
    {
        long outstanding = 0;

        for (long i = 0; i < highestSequence; i++)
        {
            if (sent[i] == 1 && Volatile.Read(ref handled[i]) == 0)
            {
                outstanding++;
            }
        }

        return outstanding;
    }

    public (long Missing, long Duplicated, long DuplicateDeliveries, long HandledButNotMarkedSent) Reconcile(long highestSequence)
    {
        long missing = 0, duplicated = 0, duplicateDeliveries = 0, unmarked = 0;

        for (long i = 0; i < highestSequence; i++)
        {
            var count = Volatile.Read(ref handled[i]);

            if (sent[i] == 1 && count == 0)
            {
                missing++;
            }

            if (sent[i] == 0 && count > 0)
            {
                unmarked++;
            }

            if (count > 1)
            {
                duplicated++;
                duplicateDeliveries += count - 1;
            }
        }

        return (missing, duplicated, duplicateDeliveries, unmarked);
    }

    public float[] Latencies(long highestSequence)
    {
        var values = new List<float>();

        for (long i = 0; i < highestSequence; i++)
        {
            if (latencyMs[i] > 0)
            {
                values.Add(latencyMs[i]);
            }
        }

        var array = values.ToArray();
        Array.Sort(array);
        return array;
    }
}
