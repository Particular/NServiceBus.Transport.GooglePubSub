namespace NServiceBus;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using Transport.GooglePubSub;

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
/// <para>
/// Publishing an interface or abstract event type throws unless <see cref="PublishTo{TEvent}"/> maps it
/// or <see cref="Publishes{TEvent}"/> declares it.
/// </para>
/// </remarks>
public sealed class PubSubEventTopology
{
    readonly ConcurrentDictionary<Type, string> publishTopics = new();

    // A base/interface event type can map to more than one topic - one per concrete implementation
    // registered via SubscribeTo<TEvent, TConcrete>() - so this accumulates rather than overwrites.
    readonly ConcurrentDictionary<Type, HashSet<string>> subscribeTopics = new();

    // SubscribeTo<TEvent, TConcrete>() registrations, kept as the concrete Type rather than resolving
    // its topic immediately: resolving eagerly would make the outcome depend on whether PublishTo for
    // TConcrete was called before or after this, which is a trap. Resolved lazily instead, in
    // GetSubscribeTopics, by which point every PublishTo/SubscribeTo call the endpoint's startup code
    // makes has already run.
    readonly ConcurrentDictionary<Type, HashSet<Type>> subscribeViaConcreteType = new();

    readonly ConcurrentDictionary<Type, byte> publishedEventTypes = new();

    /// <summary>
    /// Creates a new topology with no explicit mappings - every event type uses its default topic
    /// until <see cref="PublishTo{TEvent}"/>/<see cref="SubscribeTo{TEvent}"/> says otherwise.
    /// </summary>
    public PubSubEventTopology()
    {
    }

    // Set by GooglePubSubTransport.Initialize from GooglePubSubTransportOptions.ResourceNamePrefix,
    // once the transport's settings exist - not a constructor parameter, because Topology is a
    // public property callers configure (PublishTo/SubscribeTo) before the endpoint starts, and its
    // own constructor must stay parameterless for that existing usage.
    internal string? ResourceNamePrefix { private get; set; }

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
    /// Declares that this endpoint publishes <typeparamref name="TEvent"/>, so that installers create its topic.
    /// The topic is the one <see cref="PublishTo{TEvent}"/> maps it to, or otherwise its default topic.
    /// Publishing an interface or abstract event type without a mapping requires this declaration.
    /// </summary>
    public void Publishes<TEvent>() => Publishes(typeof(TEvent));

    /// <summary>
    /// Declares that this endpoint publishes <paramref name="eventType"/>, so that installers create its topic.
    /// The topic is the one <see cref="PublishTo(Type, string)"/> maps it to, or otherwise its default topic.
    /// Publishing an interface or abstract event type without a mapping requires this declaration.
    /// </summary>
    public void Publishes(Type eventType)
    {
        ArgumentNullException.ThrowIfNull(eventType);

        publishedEventTypes.TryAdd(eventType, 0);
    }

    /// <summary>
    /// Subscribes to <typeparamref name="TEvent"/> on the given topic instead of its default topic.
    /// </summary>
    public void SubscribeTo<TEvent>(string topicId) => SubscribeTo(typeof(TEvent), topicId);

    /// <summary>
    /// Subscribes to <paramref name="eventType"/> on the given topic instead of its default topic.
    /// Calling this more than once for the same <paramref name="eventType"/> (e.g. once per concrete
    /// implementation of a base/interface type) adds to its topics rather than replacing them.
    /// </summary>
    public void SubscribeTo(Type eventType, string topicId)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        ArgumentException.ThrowIfNullOrWhiteSpace(topicId);

        subscribeTopics.GetOrAdd(eventType, _ => []).Add(topicId);
    }

    /// <summary>
    /// Subscribes to <typeparamref name="TEvent"/> (typically a base class or interface) using the
    /// topic that <typeparamref name="TConcrete"/> is actually published to. Call once per concrete
    /// implementation <typeparamref name="TEvent"/> should receive. <typeparamref name="TConcrete"/>'s
    /// topic is resolved later, so this can be called before or after
    /// <see cref="PublishTo{TEvent}"/>/<see cref="SubscribeTo{TEvent}"/> for <typeparamref name="TConcrete"/>.
    /// </summary>
    public void SubscribeTo<TEvent, TConcrete>() where TConcrete : TEvent =>
        subscribeViaConcreteType.GetOrAdd(typeof(TEvent), _ => []).Add(typeof(TConcrete));

    internal string GetPublishTopic(Type eventType) =>
        publishTopics.TryGetValue(eventType, out var topic) ? topic : DefaultTopic(eventType);

    // Only the dispatcher calls this. Subscribers resolve SubscribeTo<TEvent, TConcrete>() through GetPublishTopic, so the check cannot live there.
    // See docs/decisions/2026-12-01-unmapped-interface-publish.md.
    internal string GetTopicToPublishTo(Type eventType)
    {
        if (publishTopics.TryGetValue(eventType, out var topic))
        {
            return topic;
        }

        if ((eventType.IsInterface || eventType.IsAbstract) && !publishedEventTypes.ContainsKey(eventType))
        {
            throw new InvalidOperationException(
                $"Cannot publish '{eventType.FullName}' because it is an interface or abstract class without a topic mapping. " +
                "Native Pub/Sub topics are per concrete event type, so only a subscriber that maps this type explicitly would receive it, " +
                "and Pub/Sub discards an event published to a topic without subscriptions. " +
                $"Call Topology.Publishes<{NameInCode(eventType)}>() to publish it to its default topic '{DefaultTopic(eventType)}', " +
                $"or Topology.PublishTo<{NameInCode(eventType)}>(topicId) to publish it to a topic you choose.");
        }

        return DefaultTopic(eventType);
    }

    /// <summary>
    /// The validated topics of the event types declared with <see cref="Publishes(Type)"/> or mapped with
    /// <see cref="PublishTo(Type, string)"/>. Resolved on each call, so the order of those calls does not matter.
    /// </summary>
    internal IReadOnlyCollection<string> GetDeclaredPublishTopics()
    {
        HashSet<string> topics = new(StringComparer.Ordinal);
        topics.UnionWith(publishedEventTypes.Keys.Select(GetPublishTopic));
        topics.UnionWith(publishTopics.Values);

        foreach (var topic in topics)
        {
            PubSubResourceName.Validate(topic);
        }

        return topics;
    }

    /// <summary>
    /// The topic(s) to subscribe to for a requested event type - usually just its own default or
    /// mapped topic, but more than one when a base/interface type has multiple
    /// <see cref="SubscribeTo{TEvent, TConcrete}"/> registrations.
    /// </summary>
    internal IReadOnlyCollection<string> GetSubscribeTopics(Type eventType)
    {
        var hasExplicitTopics = subscribeTopics.TryGetValue(eventType, out var explicitTopics);
        var hasConcreteTypes = subscribeViaConcreteType.TryGetValue(eventType, out var concreteTypes);

        if (!hasExplicitTopics && !hasConcreteTypes)
        {
            if (eventType.IsInterface || eventType.IsAbstract)
            {
                throw new InvalidOperationException(
                    $"'{eventType.FullName}' is an interface or abstract class with no explicit topic mapping. " +
                    "Native Pub/Sub topics are per concrete event type, so there is no single topic a base/interface " +
                    $"type is published to. Register one with Topology.SubscribeTo<{NameInCode(eventType)}, YourConcreteEventType>() " +
                    "for each concrete implementation this endpoint should receive.");
            }

            return [DefaultTopic(eventType)];
        }

        // Resolved here rather than when SubscribeTo<TEvent, TConcrete>() was called, so every
        // PublishTo/SubscribeTo registration made during startup is already in place by now.
        HashSet<string> topics = [.. explicitTopics ?? [], .. (concreteTypes ?? []).Select(GetPublishTopic)];
        return topics;
    }

    static string NameInCode(Type type) =>
        type.DeclaringType is { } declaringType ? $"{NameInCode(declaringType)}.{type.Name}" : type.Name;

    string DefaultTopic(Type eventType)
    {
        var eventTypeFullName = eventType.FullName ?? throw new InvalidOperationException($"'{eventType}' has no full type name.");
        var topicId = $"{ResourceNamePrefix}events.{eventTypeFullName}";
        PubSubResourceName.Validate(topicId);
        return topicId;
    }
}