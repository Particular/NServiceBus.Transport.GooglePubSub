namespace NServiceBus.Transport.GooglePubSub.Tests;

using System.Collections.Generic;
using global::Transport.GooglePubSub;
using Google.Cloud.PubSub.V1;
using NUnit.Framework;

[TestFixture]
public class PubSubMessageHeadersTests
{
    [Test]
    public void Headers_WithValues_AreWrittenAsAttributes()
    {
        var message = new PubsubMessage();

        PubSubMessageHeaders.Write(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" }, message);

        Assert.That(message.Attributes, Is.EquivalentTo(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" }));
    }

    [Test]
    public void Headers_WithEmptyValues_AreWrittenToReservedAttribute()
    {
        var message = new PubsubMessage();

        PubSubMessageHeaders.Write(new Dictionary<string, string> { ["a"] = "1", ["empty-1"] = "", ["empty-2"] = "" }, message);

        Assert.That(message.Attributes, Is.EquivalentTo(new Dictionary<string, string>
        {
            ["a"] = "1",
            [PubSubMessageHeaders.EmptyHeadersAttribute] = "empty-1\nempty-2"
        }));
    }

    [Test]
    public void Headers_RoundTrip()
    {
        var headers = new Dictionary<string, string> { ["a"] = "1", ["empty-1"] = "", ["empty-2"] = "" };
        var message = new PubsubMessage();

        PubSubMessageHeaders.Write(headers, message);

        Assert.That(PubSubMessageHeaders.Read(message), Is.EquivalentTo(headers));
    }

    [Test]
    public void Read_WithoutReservedAttribute_ReturnsAttributes()
    {
        var message = new PubsubMessage { Attributes = { ["a"] = "1" } };

        Assert.That(PubSubMessageHeaders.Read(message), Is.EquivalentTo(new Dictionary<string, string> { ["a"] = "1" }));
    }
}