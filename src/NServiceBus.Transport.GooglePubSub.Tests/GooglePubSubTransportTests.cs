namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using global::Transport.GooglePubSub;
using Google.Api.Gax;
using Microsoft.Extensions.Configuration;
using NUnit.Framework;

[TestFixture]
public class GooglePubSubTransportTests
{
    [Test]
    public void Defaults_AreSetToExpectedValues()
    {
        AssertDefaults(new GooglePubSubTransport().Settings);
    }

    [Test]
    public void Constructor_NullOptions_UsesDefaults()
    {
        AssertDefaults(new GooglePubSubTransport(null).Settings);
    }

    [Test]
    public void Bind_SetsAllScalarProperties()
    {
        var options = new GooglePubSubTransportOptions();
        ConfiguredValues().Bind(options);

        var transport = new GooglePubSubTransport(options);

        AssertConfiguredSettings(transport.Settings);
    }

    [Test]
    public void Get_BindsOptionsFromConfigurationSection()
    {
        var config = BuildConfig(new Dictionary<string, string?>
        {
            ["GooglePubSub:ProjectId"] = "my-project",
            ["GooglePubSub:PublishDelay"] = "00:00:00.025"
        });

        var options = config.GetSection("GooglePubSub").Get<GooglePubSubTransportOptions>();
        var transport = new GooglePubSubTransport(options);

        Assert.Multiple(() =>
        {
            Assert.That(options, Is.Not.Null);
            Assert.That(transport.Settings.ProjectId, Is.EqualTo("my-project"));
            Assert.That(transport.Settings.PublishDelay, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
        });
    }

    [Test]
    public void Bind_PartialConfig_LeavesUnsetPropertiesAtDefault()
    {
        var config = BuildConfig(new Dictionary<string, string?>
        {
            ["ProjectId"] = "my-project"
        });
        var options = new GooglePubSubTransportOptions();
        config.Bind(options);

        var transport = new GooglePubSubTransport(options);

        AssertDefaults(transport.Settings, expectedProjectId: "my-project");
    }

    [Test]
    public void Bind_EmptyConfig_LeavesAllPropertiesAtDefault()
    {
        var options = new GooglePubSubTransportOptions();
        BuildConfig([]).Bind(options);

        AssertDefaults(new GooglePubSubTransport(options).Settings);
    }

    [Test]
    public void Constructor_LaterOptionsMutations_DoNotChangeCapturedSettings()
    {
        var options = new GooglePubSubTransportOptions();
        ConfiguredValues().Bind(options);
        var transport = new GooglePubSubTransport(options);

        options.ProjectId = "another-project";
        options.ServiceEndpoint = "localhost:8085";
        options.EmulatorDetection = EmulatorDetection.EmulatorOnly;
        options.MaxOutstandingMessages = 10;
        options.MaxOutstandingBytes = 1024;
        options.PublishDelay = TimeSpan.FromSeconds(1);
        options.ThrowOnMissingTopicWhenPublishing = false;

        AssertConfiguredSettings(transport.Settings);
    }

    [Test]
    public void Constructor_LaterOptionsBinding_DoesNotChangeCapturedSettings()
    {
        var options = new GooglePubSubTransportOptions();
        ConfiguredValues().Bind(options);
        var transport = new GooglePubSubTransport(options);

        BuildConfig(new Dictionary<string, string?>
        {
            ["ProjectId"] = "another-project",
            ["ThrowOnMissingTopicWhenPublishing"] = "false",
            ["ServiceEndpoint"] = "localhost:8085",
            ["EmulatorDetection"] = "EmulatorOnly",
            ["MaxOutstandingMessages"] = "10",
            ["MaxOutstandingBytes"] = "1024",
            ["PublishDelay"] = "00:00:01"
        }).Bind(options);

        Assert.That(options.ProjectId, Is.EqualTo("another-project"));
        AssertConfiguredSettings(transport.Settings);
    }

    [Test]
    public void Constructor_SharedOptions_AreCapturedIndependently()
    {
        var options = new GooglePubSubTransportOptions();
        var first = new GooglePubSubTransport(options);
        ConfiguredValues().Bind(options);
        var second = new GooglePubSubTransport(options);

        options.ProjectId = "third-project";

        AssertDefaults(first.Settings);
        AssertConfiguredSettings(second.Settings);
        Assert.That(first.Topology, Is.Not.SameAs(second.Topology));
    }

    static void AssertDefaults(GooglePubSubTransportSettings settings, string? expectedProjectId = null) =>
        Assert.Multiple(() =>
        {
            Assert.That(settings.ProjectId, Is.EqualTo(expectedProjectId));
            Assert.That(settings.EmulatorDetection, Is.EqualTo(EmulatorDetection.EmulatorOrProduction));
            Assert.That(settings.ServiceEndpoint, Is.Null);
            Assert.That(settings.ThrowOnMissingTopicWhenPublishing, Is.False);
            Assert.That(settings.MaxOutstandingMessages, Is.Null);
            Assert.That(settings.MaxOutstandingBytes, Is.Null);
            Assert.That(settings.PublishDelay, Is.Null);
        });

    static void AssertConfiguredSettings(GooglePubSubTransportSettings settings) =>
        Assert.Multiple(() =>
        {
            Assert.That(settings.ProjectId, Is.EqualTo("my-project"));
            Assert.That(settings.ThrowOnMissingTopicWhenPublishing, Is.True);
            Assert.That(settings.ServiceEndpoint, Is.EqualTo("pubsub.europe-west1.rep.googleapis.com"));
            Assert.That(settings.EmulatorDetection, Is.EqualTo(EmulatorDetection.ProductionOnly));
            Assert.That(settings.MaxOutstandingMessages, Is.EqualTo(50));
            Assert.That(settings.MaxOutstandingBytes, Is.EqualTo(524_288));
            Assert.That(settings.PublishDelay, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
        });

    static IConfiguration ConfiguredValues() => BuildConfig(new Dictionary<string, string?>
    {
        ["ProjectId"] = "my-project",
        ["ThrowOnMissingTopicWhenPublishing"] = "true",
        ["ServiceEndpoint"] = "pubsub.europe-west1.rep.googleapis.com",
        ["EmulatorDetection"] = "ProductionOnly",
        ["MaxOutstandingMessages"] = "50",
        ["MaxOutstandingBytes"] = "524288",
        ["PublishDelay"] = "00:00:00.025"
    });

    static IConfiguration BuildConfig(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build();
}