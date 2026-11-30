namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Api.Gax;
using Microsoft.Extensions.Configuration;
using NUnit.Framework;

[TestFixture]
[NonParallelizable]
public class GooglePubSubTransportTests
{
    string? originalProjectId;

    [SetUp]
    public void SetProjectIdEnvironmentVariable()
    {
        originalProjectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT");
        Environment.SetEnvironmentVariable("GOOGLE_CLOUD_PROJECT", "default-project");
    }

    [TearDown]
    public void RestoreProjectIdEnvironmentVariable() =>
        Environment.SetEnvironmentVariable("GOOGLE_CLOUD_PROJECT", originalProjectId);

    [Test]
    public async Task Defaults_AreSetToExpectedValues() =>
        AssertDefaults(await new GooglePubSubTransport().CreateSettings().ConfigureAwait(false));

    [Test]
    public async Task Constructor_NullOptions_UsesDefaults() =>
        AssertDefaults(await new GooglePubSubTransport(null).CreateSettings().ConfigureAwait(false));

    [Test]
    public async Task Bind_SetsAllScalarProperties()
    {
        var options = new GooglePubSubTransportOptions();
        ConfiguredValues().Bind(options);

        var transport = new GooglePubSubTransport(options);

        AssertConfiguredSettings(await transport.CreateSettings().ConfigureAwait(false));
    }

    [Test]
    public async Task Get_BindsOptionsFromConfigurationSection()
    {
        var config = BuildConfig(new Dictionary<string, string?>
        {
            ["GooglePubSub:ProjectId"] = "my-project",
            ["GooglePubSub:PublishBatchDelay"] = "00:00:00.025"
        });

        var options = config.GetSection("GooglePubSub").Get<GooglePubSubTransportOptions>();
        var transport = new GooglePubSubTransport(options);

        var settings = await transport.CreateSettings().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(options, Is.Not.Null);
            Assert.That(settings.ProjectId, Is.EqualTo("my-project"));
            Assert.That(settings.PublishBatchDelay, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
        });
    }

    [Test]
    public async Task Bind_PartialConfig_LeavesUnsetPropertiesAtDefault()
    {
        var config = BuildConfig(new Dictionary<string, string?>
        {
            ["ProjectId"] = "my-project"
        });
        var options = new GooglePubSubTransportOptions();
        config.Bind(options);

        var transport = new GooglePubSubTransport(options);

        AssertDefaults(await transport.CreateSettings().ConfigureAwait(false), expectedProjectId: "my-project");
    }

    [Test]
    public async Task Bind_EmptyConfig_LeavesAllPropertiesAtDefault()
    {
        var options = new GooglePubSubTransportOptions();
        BuildConfig([]).Bind(options);

        AssertDefaults(await new GooglePubSubTransport(options).CreateSettings().ConfigureAwait(false));
    }

    [Test]
    public async Task Constructor_LaterOptionsMutations_DoNotChangeCapturedSettings()
    {
        var options = new GooglePubSubTransportOptions();
        ConfiguredValues().Bind(options);
        var transport = new GooglePubSubTransport(options);

        options.ProjectId = "another-project";
        options.ResourceNamePrefix = "another-prefix-";
        options.ServiceEndpoint = "localhost:8085";
        options.EmulatorDetection = EmulatorDetection.EmulatorOnly;
        options.PublishBatchMaxMessages = 10;
        options.PublishBatchMaxBytes = 1024;
        options.PublishBatchDelay = TimeSpan.FromSeconds(1);
        options.MaxAutoLeaseRenewalDuration = TimeSpan.FromMinutes(30);
        options.TimeToWaitBeforeTriggeringCircuitBreaker = TimeSpan.FromMinutes(10);

        AssertConfiguredSettings(await transport.CreateSettings().ConfigureAwait(false));
    }

    [Test]
    public async Task Constructor_LaterOptionsBinding_DoesNotChangeCapturedSettings()
    {
        var options = new GooglePubSubTransportOptions();
        ConfiguredValues().Bind(options);
        var transport = new GooglePubSubTransport(options);

        BuildConfig(new Dictionary<string, string?>
        {
            ["ProjectId"] = "another-project",
            ["ResourceNamePrefix"] = "another-prefix-",
            ["ServiceEndpoint"] = "localhost:8085",
            ["EmulatorDetection"] = "EmulatorOnly",
            ["PublishBatchMaxMessages"] = "10",
            ["PublishBatchMaxBytes"] = "1024",
            ["PublishBatchDelay"] = "00:00:01",
            ["MaxAutoLeaseRenewalDuration"] = "00:30:00",
            ["TimeToWaitBeforeTriggeringCircuitBreaker"] = "00:05:00"
        }).Bind(options);

        Assert.That(options.ProjectId, Is.EqualTo("another-project"));
        AssertConfiguredSettings(await transport.CreateSettings().ConfigureAwait(false));
    }

    [Test]
    public async Task Constructor_SharedOptions_AreCapturedIndependently()
    {
        var options = new GooglePubSubTransportOptions();
        var first = new GooglePubSubTransport(options);
        ConfiguredValues().Bind(options);
        var second = new GooglePubSubTransport(options);

        options.ProjectId = "third-project";

        AssertDefaults(await first.CreateSettings().ConfigureAwait(false));
        AssertConfiguredSettings(await second.CreateSettings().ConfigureAwait(false));
        Assert.That(first.Topology, Is.Not.SameAs(second.Topology));
    }

    [Test]
    public async Task CreateSettings_UsesCapturedOptionsAndConfiguredProjectId()
    {
        var options = new GooglePubSubTransportOptions();
        ConfiguredValues().Bind(options);
        var transport = new GooglePubSubTransport(options);

        options.ProjectId = "another-project";
        options.ResourceNamePrefix = "another-prefix-";
        options.ServiceEndpoint = "localhost:8085";
        options.EmulatorDetection = EmulatorDetection.EmulatorOnly;
        options.PublishBatchMaxMessages = 10;
        options.PublishBatchMaxBytes = 1024;
        options.PublishBatchDelay = TimeSpan.FromSeconds(1);
        options.MaxAutoLeaseRenewalDuration = TimeSpan.FromMinutes(30);
        options.TimeToWaitBeforeTriggeringCircuitBreaker = TimeSpan.FromMinutes(10);

        var settings = await transport.CreateSettings().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(settings.ProjectId, Is.EqualTo("my-project"));
            Assert.That(settings.ResourceNamePrefix, Is.EqualTo("my-prefix-"));
            Assert.That(settings.ServiceEndpoint, Is.EqualTo("pubsub.europe-west1.rep.googleapis.com"));
            Assert.That(settings.EmulatorDetection, Is.EqualTo(EmulatorDetection.ProductionOnly));
            Assert.That(settings.PublishBatchMaxMessages, Is.EqualTo(50));
            Assert.That(settings.PublishBatchMaxBytes, Is.EqualTo(524_288));
            Assert.That(settings.PublishBatchDelay, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
            Assert.That(settings.MaxAutoLeaseRenewalDuration, Is.EqualTo(TimeSpan.FromHours(1)));
            Assert.That(settings.TimeToWaitBeforeTriggeringCircuitBreaker, Is.EqualTo(TimeSpan.FromMinutes(5)));
        });
    }

    [TestCase(null)]
    [TestCase("")]
    [TestCase(" ")]
    public async Task CreateSettings_StoresDiscoveredProjectId(string? configuredProjectId)
    {
        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions
        {
            ProjectId = configuredProjectId
        });
        Environment.SetEnvironmentVariable("GOOGLE_CLOUD_PROJECT", "discovered-project");

        var settings = await transport.CreateSettings().ConfigureAwait(false);

        Assert.That(settings.ProjectId, Is.EqualTo("discovered-project"));
    }

    [TestCase(-1)]
    [TestCase(-3600)]
    public void MaxAutoLeaseRenewalDuration_Negative_Throws(int seconds) =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { MaxAutoLeaseRenewalDuration = TimeSpan.FromSeconds(seconds) });

    [Test]
    public void MaxAutoLeaseRenewalDuration_GreaterThanTwelveHours_Throws() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { MaxAutoLeaseRenewalDuration = TimeSpan.FromHours(12) + TimeSpan.FromSeconds(1) });

    [TestCase(0)]
    [TestCase(1)]
    public void MaxAutoLeaseRenewalDuration_ZeroOrPositive_IsAllowed(int seconds)
    {
        var options = new GooglePubSubTransportOptions { MaxAutoLeaseRenewalDuration = TimeSpan.FromSeconds(seconds) };

        Assert.That(options.MaxAutoLeaseRenewalDuration, Is.EqualTo(TimeSpan.FromSeconds(seconds)));
    }

    [Test]
    public void MaxAutoLeaseRenewalDuration_TwelveHours_IsAllowed()
    {
        var options = new GooglePubSubTransportOptions { MaxAutoLeaseRenewalDuration = TimeSpan.FromHours(12) };

        Assert.That(options.MaxAutoLeaseRenewalDuration, Is.EqualTo(TimeSpan.FromHours(12)));
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void TimeToWaitBeforeTriggeringCircuitBreaker_NotPositive_Throws(int seconds) =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { TimeToWaitBeforeTriggeringCircuitBreaker = TimeSpan.FromSeconds(seconds) });

    [Test]
    public void TimeToWaitBeforeTriggeringCircuitBreaker_Positive_IsAllowed()
    {
        var options = new GooglePubSubTransportOptions { TimeToWaitBeforeTriggeringCircuitBreaker = TimeSpan.FromMilliseconds(1) };

        Assert.That(options.TimeToWaitBeforeTriggeringCircuitBreaker, Is.EqualTo(TimeSpan.FromMilliseconds(1)));
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void PublishBatchMaxMessages_LessThanOne_Throws(long count) =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { PublishBatchMaxMessages = count });

    [Test]
    public void PublishBatchMaxMessages_GreaterThanOneThousand_Throws() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { PublishBatchMaxMessages = 1_001 });

    [TestCase(1L)]
    [TestCase(1_000L)]
    public void PublishBatchMaxMessages_WithinRange_IsAllowed(long count)
    {
        var options = new GooglePubSubTransportOptions { PublishBatchMaxMessages = count };

        Assert.That(options.PublishBatchMaxMessages, Is.EqualTo(count));
    }

    [TestCase(0L)]
    [TestCase(-1L)]
    public void PublishBatchMaxBytes_LessThanOne_Throws(long bytes) =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { PublishBatchMaxBytes = bytes });

    [Test]
    public void PublishBatchMaxBytes_GreaterThanTenMillion_Throws() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { PublishBatchMaxBytes = 10_000_001 });

    [TestCase(1L)]
    [TestCase(10_000_000L)]
    public void PublishBatchMaxBytes_WithinRange_IsAllowed(long bytes)
    {
        var options = new GooglePubSubTransportOptions { PublishBatchMaxBytes = bytes };

        Assert.That(options.PublishBatchMaxBytes, Is.EqualTo(bytes));
    }

    [TestCase(0)]
    [TestCase(-1)]
    public void PublishBatchDelay_NotPositive_Throws(int seconds) =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new GooglePubSubTransportOptions { PublishBatchDelay = TimeSpan.FromSeconds(seconds) });

    [Test]
    public void PublishBatchDelay_Positive_IsAllowed()
    {
        var options = new GooglePubSubTransportOptions { PublishBatchDelay = TimeSpan.FromMilliseconds(1) };

        Assert.That(options.PublishBatchDelay, Is.EqualTo(TimeSpan.FromMilliseconds(1)));
    }

    static void AssertDefaults(GooglePubSubTransportSettings settings, string expectedProjectId = "default-project") =>
        Assert.Multiple(() =>
        {
            Assert.That(settings.ProjectId, Is.EqualTo(expectedProjectId));
            Assert.That(settings.ResourceNamePrefix, Is.Null);
            Assert.That(settings.EmulatorDetection, Is.EqualTo(EmulatorDetection.ProductionOnly));
            Assert.That(settings.ServiceEndpoint, Is.Null);
            Assert.That(settings.PublishBatchMaxMessages, Is.Null);
            Assert.That(settings.PublishBatchMaxBytes, Is.Null);
            Assert.That(settings.PublishBatchDelay, Is.Null);
            Assert.That(settings.MaxAutoLeaseRenewalDuration, Is.Null);
            Assert.That(settings.TimeToWaitBeforeTriggeringCircuitBreaker, Is.Null);
        });

    static void AssertConfiguredSettings(GooglePubSubTransportSettings settings) =>
        Assert.Multiple(() =>
        {
            Assert.That(settings.ProjectId, Is.EqualTo("my-project"));
            Assert.That(settings.ResourceNamePrefix, Is.EqualTo("my-prefix-"));
            Assert.That(settings.ServiceEndpoint, Is.EqualTo("pubsub.europe-west1.rep.googleapis.com"));
            Assert.That(settings.EmulatorDetection, Is.EqualTo(EmulatorDetection.ProductionOnly));
            Assert.That(settings.PublishBatchMaxMessages, Is.EqualTo(50));
            Assert.That(settings.PublishBatchMaxBytes, Is.EqualTo(524_288));
            Assert.That(settings.PublishBatchDelay, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
            Assert.That(settings.MaxAutoLeaseRenewalDuration, Is.EqualTo(TimeSpan.FromHours(1)));
            Assert.That(settings.TimeToWaitBeforeTriggeringCircuitBreaker, Is.EqualTo(TimeSpan.FromMinutes(5)));
        });

    static IConfiguration ConfiguredValues() => BuildConfig(new Dictionary<string, string?>
    {
        ["ProjectId"] = "my-project",
        ["ResourceNamePrefix"] = "my-prefix-",
        ["ServiceEndpoint"] = "pubsub.europe-west1.rep.googleapis.com",
        ["EmulatorDetection"] = "ProductionOnly",
        ["PublishBatchMaxMessages"] = "50",
        ["PublishBatchMaxBytes"] = "524288",
        ["PublishBatchDelay"] = "00:00:00.025",
        ["MaxAutoLeaseRenewalDuration"] = "01:00:00",
        ["TimeToWaitBeforeTriggeringCircuitBreaker"] = "00:05:00"
    });

    static IConfiguration BuildConfig(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build();
}