namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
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

    static async Task<GooglePubSubTransportInfrastructure> CreateInfrastructure(string? resourceNamePrefix, CancellationToken cancellationToken, ReceiveSettings[]? receiverSettings = null, string[]? sendingAddresses = null)
    {
        var options = new GooglePubSubTransportOptions { ProjectId = "project", ResourceNamePrefix = resourceNamePrefix };
        var settings = await new GooglePubSubTransport(options).CreateSettings(cancellationToken).ConfigureAwait(false);
        var hostSettings = new HostSettings("endpoint", string.Empty, new StartupDiagnosticEntries(), (_, _, _) => { }, true);

        return new GooglePubSubTransportInfrastructure(settings, new PubSubEventTopology(), hostSettings, receiverSettings ?? [], sendingAddresses ?? []);
    }
}
