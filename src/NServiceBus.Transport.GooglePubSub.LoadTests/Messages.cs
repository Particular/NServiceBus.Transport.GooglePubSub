namespace NServiceBus.Transport.GooglePubSub.LoadTests;

public sealed class LoadEvent : IEvent
{
    public long Sequence { get; set; }
    public long SentAtUtcTicks { get; set; }
}

public sealed class LoadCommand : ICommand
{
    public long Sequence { get; set; }
    public long SentAtUtcTicks { get; set; }
}

sealed class LoadMessageHandler : IHandleMessages<LoadEvent>, IHandleMessages<LoadCommand>
{
    public Task Handle(LoadEvent message, IMessageHandlerContext context)
    {
        LoadRun.Tracker.Handle(message.Sequence, message.SentAtUtcTicks);
        return Task.CompletedTask;
    }

    public Task Handle(LoadCommand message, IMessageHandlerContext context)
    {
        LoadRun.Tracker.Handle(message.Sequence, message.SentAtUtcTicks);
        return Task.CompletedTask;
    }
}
