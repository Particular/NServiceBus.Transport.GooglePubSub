namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

[TestFixture]
public class GooglePubSubTransportInfrastructureTests
{
    [Test]
    public async Task WhenAllOrAggregate_SingleFailure_ThrowsItUnwrapped()
    {
        var exception = await Assert.CatchAsync(() =>
            GooglePubSubTransportInfrastructure.ProvisionQueues([Task.FromException(new InvalidOperationException("boom"))])).ConfigureAwait(false);

        Assert.That(exception, Is.TypeOf<InvalidOperationException>());
    }

    [Test]
    public async Task WhenAllOrAggregate_MultipleFailures_ThrowsAllOfThem()
    {
        var exception = await Assert.CatchAsync(() =>
            GooglePubSubTransportInfrastructure.ProvisionQueues([
                Task.FromException(new InvalidOperationException("first")),
                Task.FromException(new ArgumentException("second"))
            ])).ConfigureAwait(false);

        var aggregate = exception as AggregateException;

        Assert.That(aggregate, Is.Not.Null);
        Assert.That(aggregate!.InnerExceptions, Has.Count.EqualTo(2));
        Assert.That(aggregate.InnerExceptions, Has.Some.TypeOf<InvalidOperationException>());
        Assert.That(aggregate.InnerExceptions, Has.Some.TypeOf<ArgumentException>());
    }

    [Test]
    public async Task WhenAllOrAggregate_NoFailures_CompletesNormally() =>
        await Assert.DoesNotThrowAsync(() => GooglePubSubTransportInfrastructure.ProvisionQueues([Task.CompletedTask, Task.CompletedTask])).ConfigureAwait(false);

    [Test]
    public async Task ToTransportAddress_NoPrefix_ReturnsAddressUnchanged()
    {
        var infrastructure = await CreateInfrastructure(resourceNamePrefix: null, CancellationToken.None).ConfigureAwait(false);

        Assert.That(infrastructure.ToTransportAddress(new QueueAddress("queue")), Is.EqualTo("queue"));
    }

    [Test]
    public async Task ToTransportAddress_WithPrefix_PrependsPrefix()
    {
        var infrastructure = await CreateInfrastructure(resourceNamePrefix: "dev-", CancellationToken.None).ConfigureAwait(false);

        Assert.That(infrastructure.ToTransportAddress(new QueueAddress("queue", discriminator: "discriminator", qualifier: "qualifier")), Is.EqualTo("dev-qualifier.queue-discriminator"));
    }

    [Test]
    public async Task ErrorQueueAddresses_WithPrefix_PrependsPrefix()
    {
        var receivers = new[] { new ReceiveSettings("main", new QueueAddress("input"), false, false, "error") };
        var infrastructure = await CreateInfrastructure(resourceNamePrefix: "dev-", CancellationToken.None, receiverSettings: receivers).ConfigureAwait(false);

        Assert.That(infrastructure.ErrorQueueAddresses, Is.EqualTo(new[] { "dev-error" }));
    }

    [Test]
    public async Task SendingAddresses_WithPrefix_PrependsPrefix()
    {
        var infrastructure = await CreateInfrastructure(resourceNamePrefix: "dev-", CancellationToken.None, sendingAddresses: ["audit"]).ConfigureAwait(false);

        Assert.That(infrastructure.SendingAddresses, Is.EqualTo(new[] { "dev-audit" }));
    }

    [Test]
    public async Task DeclaredEventTopics_WithPrefix_ResolvesAfterPrefixIsKnown()
    {
        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project", ResourceNamePrefix = "dev-" });
        transport.Topology.Publishes<SomeEvent>();
        var hostSettings = new HostSettings("endpoint", string.Empty, new StartupDiagnosticEntries(), (_, _, _) => { }, false);

        var infrastructure = (GooglePubSubTransportInfrastructure)await transport.Initialize(hostSettings, [], []).ConfigureAwait(false);

        Assert.That(infrastructure.DeclaredEventTopics, Is.EquivalentTo(new[] { $"dev-events.{typeof(SomeEvent).FullName}" }));
    }

    [Test]
    public void Initialize_InvalidMappedTopicWithInstallersDisabled_Throws()
    {
        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project" });
        transport.Topology.PublishTo<SomeEvent>("goog-topic");
        var hostSettings = new HostSettings("endpoint", string.Empty, new StartupDiagnosticEntries(), (_, _, _) => { }, false);

        Assert.That(async () => await transport.Initialize(hostSettings, [], []).ConfigureAwait(false), Throws.ArgumentException);
    }

    [Test]
    public async Task Constructor_EmulatorHostSetAndNotProductionOnly_LogsWarning()
    {
        var original = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", "localhost:8085");
        try
        {
            var logger = new CapturingLogger();
            await CreateInfrastructure(resourceNamePrefix: null, CancellationToken.None,
                emulatorDetection: EmulatorDetection.EmulatorOrProduction, logger: logger).ConfigureAwait(false);

            Assert.That(logger.Warnings, Has.Some.Contains("PUBSUB_EMULATOR_HOST"));
        }
        finally
        {
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", original);
        }
    }

    [Test]
    public async Task Constructor_EmulatorHostSetAndEmulatorOnly_LogsInformationNotWarning()
    {
        var original = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", "localhost:8085");
        try
        {
            var logger = new CapturingLogger();
            await CreateInfrastructure(resourceNamePrefix: null, CancellationToken.None,
                emulatorDetection: EmulatorDetection.EmulatorOnly, logger: logger).ConfigureAwait(false);

            Assert.Multiple(() =>
            {
                Assert.That(logger.Information, Has.Some.Contains("localhost:8085"));
                Assert.That(logger.Warnings, Is.Empty);
            });
        }
        finally
        {
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", original);
        }
    }

    [Test]
    public async Task Constructor_EmulatorHostSetButProductionOnly_DoesNotLogWarning()
    {
        var original = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", "localhost:8085");
        try
        {
            var logger = new CapturingLogger();
            await CreateInfrastructure(resourceNamePrefix: null, CancellationToken.None,
                emulatorDetection: EmulatorDetection.ProductionOnly, logger: logger).ConfigureAwait(false);

            Assert.That(logger.Warnings, Is.Empty);
        }
        finally
        {
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", original);
        }
    }

    [Test]
    public async Task Constructor_EmulatorHostSetButNone_DoesNotLogEmulatorUse()
    {
        var original = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", "localhost:8085");
        try
        {
            var logger = new CapturingLogger();
            await CreateInfrastructure(resourceNamePrefix: null, CancellationToken.None,
                emulatorDetection: EmulatorDetection.None, logger: logger).ConfigureAwait(false);

            Assert.Multiple(() =>
            {
                Assert.That(logger.Warnings, Is.Empty);
                Assert.That(logger.Information, Has.None.Contains("localhost:8085"));
            });
        }
        finally
        {
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", original);
        }
    }

    [Test]
    public async Task Constructor_EmulatorHostNotSet_DoesNotLogWarning()
    {
        var logger = new CapturingLogger();
        await CreateInfrastructure(resourceNamePrefix: null, CancellationToken.None,
            emulatorDetection: EmulatorDetection.EmulatorOrProduction, logger: logger).ConfigureAwait(false);

        Assert.That(logger.Warnings, Is.Empty);
    }

    static async Task<GooglePubSubTransportInfrastructure> CreateInfrastructure(string? resourceNamePrefix, CancellationToken cancellationToken, ReceiveSettings[]? receiverSettings = null, string[]? sendingAddresses = null, EmulatorDetection? emulatorDetection = null, ILogger? logger = null)
    {
        var options = new GooglePubSubTransportOptions { ProjectId = "project", ResourceNamePrefix = resourceNamePrefix };
        if (emulatorDetection is { } detection)
        {
            options.EmulatorDetection = detection;
        }

        var settings = await new GooglePubSubTransport(options).CreateSettings(cancellationToken).ConfigureAwait(false);
        var hostSettings = new HostSettings("endpoint", string.Empty, new StartupDiagnosticEntries(), (_, _, _) => { }, true);

        if (logger is not null)
        {
            var services = new ServiceCollection();
            services.AddSingleton<ILoggerFactory>(new LoggerFactory([(ILoggerProvider)logger]));
            hostSettings.ServiceProvider = services.BuildServiceProvider();
        }

        return new GooglePubSubTransportInfrastructure(settings, new PubSubEventTopology(), hostSettings, receiverSettings ?? [], sendingAddresses ?? []);
    }

    sealed class SomeEvent : IEvent;
}