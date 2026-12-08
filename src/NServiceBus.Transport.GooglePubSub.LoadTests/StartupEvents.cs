namespace NServiceBus.Transport.GooglePubSub.LoadTests;

using System.Collections.Concurrent;
using System.Reflection;
using System.Reflection.Emit;

/// <summary>
/// Base type of the event types that <c>--event-types</c> generates at run time.
/// </summary>
public abstract class StartupEvent : IEvent
{
}

/// <summary>
/// Base type of the generated handlers. Each generated event type gets its own closed subclass, so
/// auto-subscribe subscribes the endpoint to every generated event type at startup.
/// </summary>
public abstract class StartupHandler<TEvent> : IHandleMessages<TEvent> where TEvent : StartupEvent
{
    public Task Handle(TEvent message, IMessageHandlerContext context)
    {
        StartupEvents.MarkHandled(typeof(TEvent));
        return Task.CompletedTask;
    }
}

static class StartupEvents
{
    static readonly ConcurrentDictionary<Type, int> Handled = new();

    public static int HandledTypes => Handled.Count;

    public static void MarkHandled(Type eventType) => Handled.AddOrUpdate(eventType, 1, (_, count) => count + 1);

    // Generated at run time, so a run can subscribe to any number of event types without a source file per type.
    public static (IReadOnlyList<Type> EventTypes, IReadOnlyList<Type> HandlerTypes) Create(int count)
    {
        var assembly = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("NServiceBus.Transport.GooglePubSub.LoadTests.StartupEvents"), AssemblyBuilderAccess.Run);
        var module = assembly.DefineDynamicModule("StartupEvents");
        var eventTypes = new List<Type>(count);
        var handlerTypes = new List<Type>(count);

        for (var i = 1; i <= count; i++)
        {
            var name = $"{typeof(StartupEvent).Namespace}.StartupEvent{i:D4}";

            var eventBuilder = module.DefineType(name, TypeAttributes.Public | TypeAttributes.Sealed, typeof(StartupEvent));
            eventBuilder.DefineDefaultConstructor(MethodAttributes.Public);
            var eventType = eventBuilder.CreateType();

            var handlerBuilder = module.DefineType($"{name}Handler", TypeAttributes.Public | TypeAttributes.Sealed, typeof(StartupHandler<>).MakeGenericType(eventType));
            handlerBuilder.DefineDefaultConstructor(MethodAttributes.Public);

            eventTypes.Add(eventType);
            handlerTypes.Add(handlerBuilder.CreateType());
        }

        return (eventTypes, handlerTypes);
    }
}
