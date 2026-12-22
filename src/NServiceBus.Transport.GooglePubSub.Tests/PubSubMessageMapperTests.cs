namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using NServiceBus.Performance.TimeToBeReceived;
using NUnit.Framework;
using Encoding = System.Text.Encoding;

[TestFixture]
public class PubSubMessageMapperTests
{
    static readonly byte[] Body = Encoding.UTF8.GetBytes("body");

    [Test]
    public void ToPubsubMessage_AllHeadersFit_WritesAttributesAndBody()
    {
        var headers = new Dictionary<string, string> { ["a"] = "1", ["b"] = new string('x', 1024) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Is.EquivalentTo(headers));
            Assert.That(message.Data.ToByteArray(), Is.EqualTo(Body));
        });
    }

    [TestCase(256, 'k', 1024, 'x')]
    [TestCase(128, 'é', 512, 'é')]
    public void ToPubsubMessage_NameAndValueAtTheLimit_WritesAttributes(int keyLength, char keyCharacter, int valueLength, char valueCharacter)
    {
        var headers = new Dictionary<string, string> { [new string(keyCharacter, keyLength)] = new string(valueCharacter, valueLength) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Is.EquivalentTo(headers));
            Assert.That(message.Data.ToByteArray(), Is.EqualTo(Body));
        });
    }

    [TestCase(1025, 'x')]
    [TestCase(513, 'é')]
    public void ToPubsubMessage_ValueTooLarge_MovesHeaderToBody(int length, char character)
    {
        var headers = new Dictionary<string, string> { ["small"] = "1", ["large"] = new string(character, length) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        var (overflowHeaders, body) = ReadOverflow(message);
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes.Keys, Is.EquivalentTo(new[] { "small", PubSubMessageMapper.OverflowHeadersLengthAttribute }));
            Assert.That(overflowHeaders, Is.EquivalentTo(new Dictionary<string, string> { ["large"] = headers["large"] }));
            Assert.That(body, Is.EqualTo(Body));
        });
    }

    [TestCase(257, 'k')]
    [TestCase(129, 'é')]
    public void ToPubsubMessage_KeyTooLarge_MovesHeaderToBody(int length, char character)
    {
        var key = new string(character, length);
        var headers = new Dictionary<string, string> { [key] = "1" };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        var (overflowHeaders, body) = ReadOverflow(message);
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes.Keys, Is.EquivalentTo(new[] { PubSubMessageMapper.OverflowHeadersLengthAttribute }));
            Assert.That(overflowHeaders, Is.EquivalentTo(headers));
            Assert.That(body, Is.EqualTo(Body));
        });
    }

    [Test]
    public void ToPubsubMessage_MaxAttributesHeaders_WritesAttributesAndBody()
    {
        var headers = Enumerable.Range(0, 100).ToDictionary(i => $"header-{i}", i => i.ToString());

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Is.EquivalentTo(headers));
            Assert.That(message.Data.ToByteArray(), Is.EqualTo(Body));
        });
    }

    [Test]
    public void ToPubsubMessage_OneHeaderOverMaxAttributes_KeepsAttributeForOverflowLength()
    {
        var headers = Enumerable.Range(0, 101).ToDictionary(i => $"header-{i}", i => i.ToString());

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        var (overflowHeaders, body) = ReadOverflow(message);
        var attributeHeaders = message.Attributes.Where(attribute => attribute.Key != PubSubMessageMapper.OverflowHeadersLengthAttribute);
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Has.Count.EqualTo(100));
            Assert.That(overflowHeaders, Has.Count.EqualTo(2));
            Assert.That(attributeHeaders.Concat(overflowHeaders), Is.EquivalentTo(headers));
            Assert.That(body, Is.EqualTo(Body));
        });
    }

    [Test]
    public void ToPubsubMessage_MaxAttributesHeadersWithOneTooLarge_KeepsAttributeForOverflowLength()
    {
        var headers = Enumerable.Range(0, 100).ToDictionary(i => $"header-{i}", i => i.ToString());
        headers["header-99"] = new string('x', 1025);

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        var (overflowHeaders, body) = ReadOverflow(message);
        var attributeHeaders = message.Attributes.Where(attribute => attribute.Key != PubSubMessageMapper.OverflowHeadersLengthAttribute);
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Has.Count.EqualTo(100));
            Assert.That(attributeHeaders.Concat(overflowHeaders), Is.EquivalentTo(headers));
            Assert.That(body, Is.EqualTo(Body));
        });
    }

    [Test]
    public void ToPubsubMessage_TooManyHeaders_MovesRemainingHeadersToBody()
    {
        var headers = Enumerable.Range(0, 150).ToDictionary(i => $"header-{i}", i => i.ToString());

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        var (overflowHeaders, body) = ReadOverflow(message);
        var attributeHeaders = message.Attributes.Where(attribute => attribute.Key != PubSubMessageMapper.OverflowHeadersLengthAttribute);
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Has.Count.EqualTo(100));
            Assert.That(attributeHeaders.Concat(overflowHeaders), Is.EquivalentTo(headers));
            Assert.That(body, Is.EqualTo(Body));
        });
    }

    [Test]
    public void ToPubsubMessage_TooManyHeaders_SkipsEmptyValues()
    {
        var headers = Enumerable.Range(0, 150).ToDictionary(i => $"header-{i}", i => i.ToString());
        headers["header-149"] = string.Empty;

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        var (overflowHeaders, _) = ReadOverflow(message);
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes.ContainsKey("header-149"), Is.False);
            Assert.That(overflowHeaders.ContainsKey("header-149"), Is.False);
        });
    }

    [Test]
    public void ToPubsubMessage_EmptyBodyWithOverflow_WritesOnlyHeaders()
    {
        var headers = new Dictionary<string, string> { ["large"] = new string('x', 1025) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, ReadOnlyMemory<byte>.Empty)));

        var (overflowHeaders, body) = ReadOverflow(message);
        Assert.Multiple(() =>
        {
            Assert.That(overflowHeaders, Is.EquivalentTo(headers));
            Assert.That(body, Is.Empty);
        });
    }

    [Test]
    public void ToPubsubMessage_HeaderNamedAsOverflowLengthAttribute_Throws()
    {
        var headers = new Dictionary<string, string> { [PubSubMessageMapper.OverflowHeadersLengthAttribute] = "1" };

        var exception = Assert.Throws<InvalidOperationException>(() => PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body))));

        Assert.That(exception!.Message, Does.Contain(PubSubMessageMapper.OverflowHeadersLengthAttribute).And.Contain("'id'"));
    }

    [Test]
    public void ToPubsubMessage_HeaderNamedAsTimeToBeReceivedAttribute_Throws()
    {
        var headers = new Dictionary<string, string> { [PubSubMessageMapper.TimeToBeReceivedAttribute] = "1" };

        var exception = Assert.Throws<InvalidOperationException>(() => PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body))));

        Assert.That(exception!.Message, Does.Contain(PubSubMessageMapper.TimeToBeReceivedAttribute).And.Contain("'id'"));
    }

    [Test]
    public void ToPubsubMessage_SkipsNullHeaderValues()
    {
        // A pipeline behavior can set a header to null, as the When_message_has_no_id_header acceptance test does.
        var headers = new Dictionary<string, string> { ["present"] = "value", ["cleared"] = null! };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body)));

        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes["present"], Is.EqualTo("value"));
            Assert.That(message.Attributes.ContainsKey("cleared"), Is.False);
        });
    }

    [Test]
    public void ToPubsubMessage_WithTimeToBeReceived_WritesAttribute()
    {
        var properties = new DispatchProperties { DiscardIfNotReceivedBefore = new DiscardIfNotReceivedBefore(TimeSpan.FromMinutes(5)) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", [], Body), properties));

        Assert.That(message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute], Is.EqualTo(TimeSpan.FromMinutes(5).ToString("c", CultureInfo.InvariantCulture)));
    }

    [Test]
    public void ToPubsubMessage_WithoutTimeToBeReceived_OmitsAttribute()
    {
        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", [], Body)));

        Assert.That(message.Attributes.ContainsKey(PubSubMessageMapper.TimeToBeReceivedAttribute), Is.False);
    }

    [Test]
    public void ToPubsubMessage_TimeToBeReceivedIsMaxValue_OmitsAttribute()
    {
        var properties = new DispatchProperties { DiscardIfNotReceivedBefore = new DiscardIfNotReceivedBefore(TimeSpan.MaxValue) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", [], Body), properties));

        Assert.That(message.Attributes.ContainsKey(PubSubMessageMapper.TimeToBeReceivedAttribute), Is.False);
    }

    [Test]
    public void ToPubsubMessage_TooManyHeadersWithTimeToBeReceived_ReservesSlotForBoth()
    {
        var headers = Enumerable.Range(0, 150).ToDictionary(i => $"header-{i}", i => i.ToString());
        var properties = new DispatchProperties { DiscardIfNotReceivedBefore = new DiscardIfNotReceivedBefore(TimeSpan.FromMinutes(5)) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body), properties));

        var (overflowHeaders, body) = ReadOverflow(message);
        var attributeHeaders = message.Attributes.Where(attribute =>
            attribute.Key is not (PubSubMessageMapper.OverflowHeadersLengthAttribute or PubSubMessageMapper.TimeToBeReceivedAttribute));
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Has.Count.EqualTo(100));
            Assert.That(message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute], Is.EqualTo(TimeSpan.FromMinutes(5).ToString("c", CultureInfo.InvariantCulture)));
            Assert.That(attributeHeaders.Concat(overflowHeaders), Is.EquivalentTo(headers));
            Assert.That(body, Is.EqualTo(Body));
        });
    }

    [Test]
    public void ToPubsubMessage_MaxAttributesHeadersWithTimeToBeReceived_EvictsForTheSlot()
    {
        // Every header fits individually, and nothing overflows for its own reason - only combining with
        // TimeToBeReceived's own reserved slot should push the count over the limit and force an eviction.
        // 98 headers as attributes + the overflow-length attribute + TimeToBeReceived = 100; the other 2
        // headers (the one the loop's reserved slot already excludes, and the one evicted to free a slot
        // for the overflow-length attribute itself) move to the body.
        var headers = Enumerable.Range(0, 100).ToDictionary(i => $"header-{i}", i => i.ToString());
        var properties = new DispatchProperties { DiscardIfNotReceivedBefore = new DiscardIfNotReceivedBefore(TimeSpan.FromMinutes(5)) };

        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, Body), properties));

        var (overflowHeaders, body) = ReadOverflow(message);
        var attributeHeaders = message.Attributes.Where(attribute =>
            attribute.Key is not (PubSubMessageMapper.OverflowHeadersLengthAttribute or PubSubMessageMapper.TimeToBeReceivedAttribute));
        Assert.Multiple(() =>
        {
            Assert.That(message.Attributes, Has.Count.EqualTo(100));
            Assert.That(overflowHeaders, Has.Count.EqualTo(2));
            Assert.That(message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute], Is.EqualTo(TimeSpan.FromMinutes(5).ToString("c", CultureInfo.InvariantCulture)));
            Assert.That(attributeHeaders.Concat(overflowHeaders), Is.EquivalentTo(headers));
            Assert.That(body, Is.EqualTo(Body));
        });
    }

    [TestCaseSource(nameof(RoundTripCases))]
    public void FromPubsubMessage_ReturnsHeadersAndBodyAsSent(Dictionary<string, string> headers, byte[] body)
    {
        var message = PubSubMessageMapper.ToPubsubMessage(Operation(new OutgoingMessage("id", headers, body)));

        var (receivedHeaders, receivedBody) = PubSubMessageMapper.FromPubsubMessage(message);

        Assert.Multiple(() =>
        {
            Assert.That(receivedHeaders, Is.EquivalentTo(headers));
            Assert.That(receivedBody.ToArray(), Is.EqualTo(body));
        });
    }

    [Test]
    public void FromPubsubMessage_OverflowHeadersAreJsonNull_ThrowsJsonException()
    {
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8("nullbody"),
            Attributes = { [PubSubMessageMapper.OverflowHeadersLengthAttribute] = "4" }
        };

        Assert.Throws<JsonException>(() => PubSubMessageMapper.FromPubsubMessage(message));
    }

    [Test]
    public void FromPubsubMessage_ContentTypeAttribute_SetsContentTypeHeader()
    {
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8("body"),
            Attributes = { [PubSubMessageMapper.ContentTypeAttribute] = "application/cloudevents+json; charset=utf-8" }
        };

        var (headers, _) = PubSubMessageMapper.FromPubsubMessage(message);

        Assert.Multiple(() =>
        {
            Assert.That(headers[Headers.ContentType], Is.EqualTo("application/cloudevents+json; charset=utf-8"));
            Assert.That(headers[PubSubMessageMapper.ContentTypeAttribute], Is.EqualTo("application/cloudevents+json; charset=utf-8"));
        });
    }

    [Test]
    public void FromPubsubMessage_ContentTypeHeaderInAttributes_KeepsIt()
    {
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8("body"),
            Attributes =
            {
                [Headers.ContentType] = "application/json",
                [PubSubMessageMapper.ContentTypeAttribute] = "text/plain"
            }
        };

        var (headers, _) = PubSubMessageMapper.FromPubsubMessage(message);

        Assert.That(headers[Headers.ContentType], Is.EqualTo("application/json"));
    }

    [Test]
    public void FromPubsubMessage_ContentTypeHeaderInOverflow_KeepsIt()
    {
        var overflow = JsonSerializer.SerializeToUtf8Bytes(new Dictionary<string, string> { [Headers.ContentType] = "application/json" });
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFrom([.. overflow, .. Body]),
            Attributes =
            {
                [PubSubMessageMapper.OverflowHeadersLengthAttribute] = overflow.Length.ToString(CultureInfo.InvariantCulture),
                [PubSubMessageMapper.ContentTypeAttribute] = "text/plain"
            }
        };

        var (headers, body) = PubSubMessageMapper.FromPubsubMessage(message);

        Assert.Multiple(() =>
        {
            Assert.That(headers[Headers.ContentType], Is.EqualTo("application/json"));
            Assert.That(body.ToArray(), Is.EqualTo(Body));
        });
    }

    [TestCase("Content-Type")]
    [TestCase("CONTENT-TYPE")]
    [TestCase("contenttype")]
    public void FromPubsubMessage_OtherContentTypeAttributeNames_AreNotRead(string attributeName)
    {
        var message = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8("body"),
            Attributes = { [attributeName] = "application/json" }
        };

        var (headers, _) = PubSubMessageMapper.FromPubsubMessage(message);

        Assert.That(headers, Does.Not.ContainKey(Headers.ContentType));
    }

    static IEnumerable<TestCaseData> RoundTripCases()
    {
        yield return new TestCaseData(new Dictionary<string, string> { ["a"] = "1" }, Body).SetName("All headers fit");
        yield return new TestCaseData(new Dictionary<string, string> { ["a"] = "1", ["large"] = new string('x', 1025) }, Body).SetName("Value too large");
        yield return new TestCaseData(new Dictionary<string, string> { [new string('k', 257)] = "1" }, Body).SetName("Key too large");
        yield return new TestCaseData(Enumerable.Range(0, 150).ToDictionary(i => $"header-{i}", i => i.ToString()), Body).SetName("Too many headers");
        yield return new TestCaseData(Enumerable.Range(0, 101).ToDictionary(i => $"header-{i}", i => i.ToString()), Body).SetName("One header over max attributes");
        yield return new TestCaseData(new Dictionary<string, string> { ["large"] = new string('x', 1025) }, Array.Empty<byte>()).SetName("Empty body with overflow");
    }

    static IOutgoingTransportOperation Operation(OutgoingMessage message, DispatchProperties? properties = null) =>
        new UnicastTransportOperation(message, "destination", properties ?? []);

    static (Dictionary<string, string> Headers, byte[] Body) ReadOverflow(PubsubMessage message)
    {
        var length = int.Parse(message.Attributes[PubSubMessageMapper.OverflowHeadersLengthAttribute]);
        var data = message.Data.ToByteArray();
        var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(data.AsSpan(0, length))!;
        return (headers, data[length..]);
    }
}