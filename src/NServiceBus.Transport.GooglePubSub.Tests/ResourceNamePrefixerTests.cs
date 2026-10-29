namespace NServiceBus.Transport.GooglePubSub.Tests;

using global::Transport.GooglePubSub;
using NUnit.Framework;

[TestFixture]
public class ResourceNamePrefixerTests
{
    [Test]
    public void Apply_NoPrefixConfigured_ReturnsDestinationUnchanged() =>
        Assert.That(ResourceNamePrefixer.Apply(null, "destination"), Is.EqualTo("destination"));

    [Test]
    public void Apply_DestinationWithoutPrefix_PrependsPrefix() =>
        Assert.That(ResourceNamePrefixer.Apply("dev-", "destination"), Is.EqualTo("dev-destination"));

    [Test]
    public void Apply_DestinationAlreadyHasPrefix_IsIdempotent() =>
        Assert.That(ResourceNamePrefixer.Apply("dev-", "dev-destination"), Is.EqualTo("dev-destination"));
}
