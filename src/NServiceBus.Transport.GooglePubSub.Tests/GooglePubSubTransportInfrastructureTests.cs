namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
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
}
