namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;

/// <summary>
/// Maps event types to Pub/Sub topics for native publish/subscribe.
/// </summary>
/// <remarks>
/// By default, an event type's topic is derived from its full type name, prefixed with "events."
/// so it can never collide with Pub/Sub's reserved "goog" topic-name prefix regardless of the
/// event's own namespace. Use <see cref="PublishTo{TEvent}"/>/<see cref="SubscribeTo{TEvent}"/> to
/// override that default for a given type.
/// <para>
/// Native Pub/Sub topics are per concrete event type - there is no single topic a base class or
/// interface is published to. A handler for a base/interface event type needs an explicit
/// <see cref="SubscribeTo{TEvent, TConcrete}"/> call for each concrete implementation it should
/// receive; polymorphic dispatch is not inferred automatically.
/// </para>
/// </remarks>
public sealed class PubSubEventTopology
{
    readonly ConcurrentDictionary<Type, string> publishTopics = new();
    readonly ConcurrentDictionary<Type, string> subscribeTopics = new();

    /// <summary>
    /// Creates a new topology with no explicit mappings - every event type uses its default topic
    /// until <see cref="PublishTo{TEvent}"/>/<see cref="SubscribeTo{TEvent}"/> says otherwise.
    /// </summary>
    public PubSubEventTopology()
    {
    }

    /// <summary>
    /// Publishes <typeparamref name="TEvent"/> to the given topic instead of its default topic.
    /// </summary>
    public void PublishTo<TEvent>(string topicId) => PublishTo(typeof(TEvent), topicId);

    /// <summary>
    /// Publishes <paramref name="eventType"/> to the given topic instead of its default topic.
    /// </summary>
    public void PublishTo(Type eventType, string topicId)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        ArgumentException.ThrowIfNullOrWhiteSpace(topicId);

        publishTopics[eventType] = topicId;
    }

    /// <summary>
    /// Subscribes to <typeparamref name="TEvent"/> on the given topic instead of its default topic.
    /// </summary>
    public void SubscribeTo<TEvent>(string topicId) => SubscribeTo(typeof(TEvent), topicId);

    /// <summary>
    /// Subscribes to <paramref name="eventType"/> on the given topic instead of its default topic.
    /// </summary>
    public void SubscribeTo(Type eventType, string topicId)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        ArgumentException.ThrowIfNullOrWhiteSpace(topicId);

        subscribeTopics[eventType] = topicId;
    }

    /// <summary>
    /// Subscribes to <typeparamref name="TEvent"/> (typically a base class or interface) using the
    /// topic that <typeparamref name="TConcrete"/> is actually published to.
    /// </summary>
    public void SubscribeTo<TEvent, TConcrete>() where TConcrete : TEvent =>
        SubscribeTo(typeof(TEvent), GetPublishTopic(typeof(TConcrete)));

    internal string GetPublishTopic(Type eventType) =>
        publishTopics.TryGetValue(eventType, out var topic) ? topic : DefaultTopic(eventType);

    internal string GetSubscribeTopic(Type eventType)
    {
        if (subscribeTopics.TryGetValue(eventType, out var topic))
        {
            return topic;
        }

        if (eventType.IsInterface || eventType.IsAbstract)
        {
            throw new InvalidOperationException(
                $"'{eventType.FullName}' is an interface or abstract class with no explicit topic mapping. " +
                "Native Pub/Sub topics are per concrete event type, so there is no single topic a base/interface " +
                $"type is published to. Register one with Topology.SubscribeTo<{eventType.Name}, YourConcreteEventType>() " +
                "for each concrete implementation this endpoint should receive.");
        }

        return DefaultTopic(eventType);
    }

    static string DefaultTopic(Type eventType)
    {
        var eventTypeFullName = eventType.FullName ?? throw new InvalidOperationException($"'{eventType}' has no full type name.");
        var topicId = $"events.{eventTypeFullName}";
        PubSubResourceName.Validate(topicId);
        return topicId;
    }
}
