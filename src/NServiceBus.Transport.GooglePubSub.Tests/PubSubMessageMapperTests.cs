namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using Google.Cloud.PubSub.V1;
using global::Transport.GooglePubSub;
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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body));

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

        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, ReadOnlyMemory<byte>.Empty));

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

        var exception = Assert.Throws<InvalidOperationException>(() => PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, Body)));

        Assert.That(exception!.Message, Does.Contain(PubSubMessageMapper.OverflowHeadersLengthAttribute).And.Contain("'id'"));
    }

    [TestCaseSource(nameof(RoundTripCases))]
    public void FromPubsubMessage_ReturnsHeadersAndBodyAsSent(Dictionary<string, string> headers, byte[] body)
    {
        var message = PubSubMessageMapper.ToPubsubMessage(new OutgoingMessage("id", headers, body));

        var (receivedHeaders, receivedBody) = PubSubMessageMapper.FromPubsubMessage(message);

        Assert.Multiple(() =>
        {
            Assert.That(receivedHeaders, Is.EquivalentTo(headers));
            Assert.That(receivedBody.ToArray(), Is.EqualTo(body));
        });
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

    static (Dictionary<string, string> Headers, byte[] Body) ReadOverflow(PubsubMessage message)
    {
        var length = int.Parse(message.Attributes[PubSubMessageMapper.OverflowHeadersLengthAttribute]);
        var data = message.Data.ToByteArray();
        var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(data.AsSpan(0, length))!;
        return (headers, data[length..]);
    }
}
