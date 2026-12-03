namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using Grpc.Core;
using NUnit.Framework;

[TestFixture]
public class ServerClockOffsetTests
{
    static readonly DateTimeOffset Now = new(2026, 11, 18, 12, 0, 0, TimeSpan.Zero);

    [Test]
    public void GetCorrectedUtcNow_NoMeasurementYet_ReturnsUncorrectedNow()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now));
    }

    [Test]
    public void Record_ValidDateHeader_CorrectsSubsequentNow()
    {
        var clock = new FixedTimeProvider(Now);
        var offset = new ServerClockOffset(clock);

        // The local clock (Now) is 2 seconds ahead of the server's, measured at the same instant.
        offset.Record(DateHeader(Now - TimeSpan.FromSeconds(2)));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now - TimeSpan.FromSeconds(2)));
    }

    [Test]
    public void Record_LocalClockBehindServer_CorrectsForward()
    {
        var clock = new FixedTimeProvider(Now);
        var offset = new ServerClockOffset(clock);

        offset.Record(DateHeader(Now + TimeSpan.FromSeconds(3)));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now + TimeSpan.FromSeconds(3)));
    }

    [Test]
    public void Record_NoDateHeader_LeavesOffsetUnchanged()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        offset.Record([]);

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now), "No date header, so no measurement was made - correction stays zero.");
    }

    [Test]
    public void Record_UnparseableDateHeader_LeavesOffsetUnchangedWithoutThrowing()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        Assert.That(() => offset.Record(DateHeader("not-a-date")), Throws.Nothing);
        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now));
    }

    [Test]
    public void Record_CalledAgain_ReplacesThePreviousMeasurement()
    {
        var clock = new FixedTimeProvider(Now);
        var offset = new ServerClockOffset(clock);

        offset.Record(DateHeader(Now - TimeSpan.FromSeconds(2)));
        offset.Record(DateHeader(Now - TimeSpan.FromSeconds(5)));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now - TimeSpan.FromSeconds(5)), "The latest measurement replaces the earlier one.");
    }

    static Metadata DateHeader(DateTimeOffset value) => DateHeader(value.ToString("r", System.Globalization.CultureInfo.InvariantCulture));

    static Metadata DateHeader(string value) => new() { { "date", value } };

    sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
