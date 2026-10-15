namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Threading;
using Microsoft.Extensions.DependencyInjection;
using NServiceBus.Extensibility;
using NServiceBus.Pipeline;

sealed class FakeRecoverabilityContext : IRecoverabilityContext, IRecoverabilityActionContext
{
    public FakeRecoverabilityContext(RecoverabilityAction recoverabilityAction, int delayedDeliveriesPerformed = 0)
    {
        RecoverabilityAction = recoverabilityAction;
        DelayedDeliveriesPerformed = delayedDeliveriesPerformed;
        Extensions.Set(TransportTransaction);
    }

    public TransportTransaction TransportTransaction { get; } = new();

    [Obsolete("Implements an obsolete interface member.")]
    public IncomingMessage FailedMessage => new(NativeMessageId, Headers, Body);

    public string MessageId => "message-id";

    public string NativeMessageId => "native-message-id";

    public Dictionary<string, string> Headers { get; } = new() { [NServiceBus.Headers.MessageId] = "message-id" };

    public ReadOnlyMemory<byte> Body => ReadOnlyMemory<byte>.Empty;

    public ReceiveProperties ReceiveProperties => ReceiveProperties.Empty;

    public Exception Exception { get; } = new InvalidOperationException("Simulated failure");

    public string ReceiveAddress => "input";

    public int ImmediateProcessingFailures => 1;

    public int DelayedDeliveriesPerformed { get; }

    public RecoverabilityConfig RecoverabilityConfiguration { get; } =
        new(new ImmediateConfig(0), new DelayedConfig(1, TimeSpan.FromSeconds(10)), new FailedConfig("error", []));

    public RecoverabilityAction RecoverabilityAction { get; set; }

    public Dictionary<string, string> Metadata { get; } = [];

    IReadOnlyDictionary<string, string> IRecoverabilityActionContext.Metadata => Metadata;

    public IServiceProvider Builder { get; } = new ServiceCollection().BuildServiceProvider();

    public CancellationToken CancellationToken => CancellationToken.None;

    public ContextBag Extensions { get; } = new();

    public IRecoverabilityActionContext PreventChanges() => this;
}