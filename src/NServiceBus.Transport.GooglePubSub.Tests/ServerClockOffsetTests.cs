namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Globalization;
using Grpc.Core;
using NUnit.Framework;

[TestFixture]
public class ServerClockOffsetTests
{
    static readonly DateTimeOffset Now = new(2026, 11, 18, 12, 0, 0, TimeSpan.Zero);
    static readonly TimeSpan HalfSecond = TimeSpan.FromMilliseconds(500);

    [Test]
    public void GetCorrectedUtcNow_NoMeasurementYet_ReturnsUncorrectedNow()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now));
    }

    [Test]
    public void Record_LocalClockAheadOfServer_CorrectsToTheMiddleOfTheServerSecond()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        offset.Record(DateHeader(Now - TimeSpan.FromSeconds(2)));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now - TimeSpan.FromSeconds(2) + HalfSecond));
    }

    [Test]
    public void Record_LocalClockBehindServer_CorrectsForward()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        offset.Record(DateHeader(Now + TimeSpan.FromSeconds(3)));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now + TimeSpan.FromSeconds(3) + HalfSecond));
    }

    [TestCase(0)]
    [TestCase(999)]
    [TestCase(1400)]
    public void Record_DifferenceWithinHeaderPrecision_AppliesNoCorrection(int localMillisecondsPastServerDate)
    {
        // A synced clock reads up to a second past the truncated header, plus response latency.
        var local = Now + TimeSpan.FromMilliseconds(localMillisecondsPastServerDate);
        var offset = new ServerClockOffset(new FixedTimeProvider(local));

        offset.Record(DateHeader(Now));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(local));
    }

    [Test]
    public void Record_NoDateHeader_LeavesOffsetUnchanged()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        offset.Record([]);

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now));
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
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        offset.Record(DateHeader(Now - TimeSpan.FromSeconds(2)));
        offset.Record(DateHeader(Now - TimeSpan.FromSeconds(5)));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now - TimeSpan.FromSeconds(5) + HalfSecond));
    }

    [Test]
    public void Record_MeasurementWithinPrecisionAfterDrift_ClearsTheCorrection()
    {
        var offset = new ServerClockOffset(new FixedTimeProvider(Now));

        offset.Record(DateHeader(Now - TimeSpan.FromSeconds(5)));
        offset.Record(DateHeader(Now));

        Assert.That(offset.GetCorrectedUtcNow(), Is.EqualTo(Now));
    }

    static Metadata DateHeader(DateTimeOffset value) => DateHeader(value.ToString("r", CultureInfo.InvariantCulture));

    static Metadata DateHeader(string value) => new() { { "date", value } };

    sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}