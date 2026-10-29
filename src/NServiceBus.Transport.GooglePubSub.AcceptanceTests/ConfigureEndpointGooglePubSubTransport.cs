namespace NServiceBus.AcceptanceTests;

using System;
using System.Threading.Tasks;
using AcceptanceTesting.Customization;
using AcceptanceTesting.Support;
using Routing;
using Routing.NativePublishSubscribe;
using Sagas;
using Versioning;
using global::Transport.GooglePubSub;

// Overrides IConfigureEndpointTestExecution's fixed signatures, which the shared acceptance-testing
// package defines without a CancellationToken parameter.
#pragma warning disable PS0018
public class ConfigureEndpointGooglePubSubTransport : IConfigureEndpointTestExecution
{
    public static readonly string ProjectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT");
    public static readonly string Credentials = Environment.GetEnvironmentVariable("GOOGLE_APPLICATION_CREDENTIALS");
    public static readonly string ResourceNamePrefix = Environment.GetEnvironmentVariable("PUBSUB_TEST_PREFIX");

    public Task Configure(string endpointName, EndpointConfiguration configuration, RunSettings settings, PublisherMetadata publisherMetadata)
    {
        if (string.IsNullOrEmpty(ProjectId))
        {
            throw new InvalidOperationException("envvar GOOGLE_CLOUD_PROJECT not set");
        }

        if (string.IsNullOrEmpty(Credentials))
        {
            throw new InvalidOperationException("envvar GOOGLE_APPLICATION_CREDENTIALS not set");
        }

        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = ProjectId, ResourceNamePrefix = ResourceNamePrefix });

        ApplyMappingsToSupportMultipleInheritance(endpointName, transport.Topology);

        configuration.UseTransport(transport);

        return Task.CompletedTask;
    }

    // PubSubEventTopology's own default (one topic per concrete event type, named after its full
    // type name) is enough for every event in these acceptance tests except the ones below, which
    // publish or subscribe through a base class or interface - native Pub/Sub topics are per
    // concrete type, so each needs an explicit SubscribeTo<TEvent, TConcrete>() registration.
    static void ApplyMappingsToSupportMultipleInheritance(string endpointName, PubSubEventTopology topology)
    {
        if (endpointName == Conventions.EndpointNamingConvention(typeof(MultiSubscribeToPolymorphicEvent.Subscriber)))
        {
            topology.SubscribeTo<MultiSubscribeToPolymorphicEvent.IMyEvent, MultiSubscribeToPolymorphicEvent.MyEvent1>();
            topology.SubscribeTo<MultiSubscribeToPolymorphicEvent.IMyEvent, MultiSubscribeToPolymorphicEvent.MyEvent2>();
        }

        // The publisher here publishes SpecificEvent and also publishes IBaseEvent directly
        // (Publish<IBaseEvent>()), which resolves on the publish side too - GetPublishTopic has no
        // interface/abstract restriction, so it would otherwise default IBaseEvent to its own topic,
        // one nothing ever subscribes to, and the dispatcher silently skips that publish. Map both
        // event types to the same explicit topic so both publishes land where the subscriber listens.
        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_subscribing_to_a_base_event.Publisher)))
        {
            topology.PublishTo<When_subscribing_to_a_base_event.SpecificEvent>(BaseEventTopic);
            topology.PublishTo<When_subscribing_to_a_base_event.IBaseEvent>(BaseEventTopic);
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_subscribing_to_a_base_event.GeneralSubscriber)))
        {
            topology.SubscribeTo<When_subscribing_to_a_base_event.IBaseEvent>(BaseEventTopic);
        }

        // These publish an interface type directly, which goes to the interface's own default topic.
        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing.Subscriber3)))
        {
            topology.SubscribeTo<When_publishing.IFoo, When_publishing.IFoo>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing_an_interface.Subscriber)))
        {
            topology.SubscribeTo<When_publishing_an_interface.IMyEvent, When_publishing_an_interface.IMyEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing_an_interface_with_unobtrusive.Subscriber)))
        {
            topology.SubscribeTo<When_publishing_an_interface_with_unobtrusive.IMyEvent, When_publishing_an_interface_with_unobtrusive.IMyEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing_pre_created_interface.Subscriber)))
        {
            topology.SubscribeTo<When_publishing_pre_created_interface.IMyEvent, When_publishing_pre_created_interface.IMyEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing_an_event_implementing_two_unrelated_interfaces.Subscriber)))
        {
            topology.SubscribeTo<When_publishing_an_event_implementing_two_unrelated_interfaces.IEventA, When_publishing_an_event_implementing_two_unrelated_interfaces.CompositeEvent>();
            topology.SubscribeTo<When_publishing_an_event_implementing_two_unrelated_interfaces.IEventB, When_publishing_an_event_implementing_two_unrelated_interfaces.CompositeEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_started_by_base_event_from_other_saga.SagaThatIsStartedByABaseEvent)))
        {
            topology.SubscribeTo<When_started_by_base_event_from_other_saga.IBaseEvent, When_started_by_base_event_from_other_saga.ISomethingHappenedEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_multiple_versions_of_a_message_is_published.V1Subscriber)))
        {
            topology.SubscribeTo<When_multiple_versions_of_a_message_is_published.V1Event, When_multiple_versions_of_a_message_is_published.V2Event>();
        }
    }

    // Topic IDs passed to PublishTo/SubscribeTo bypass ResourceNamePrefix, so prefix explicitly to keep concurrent runs apart.
    static readonly string BaseEventTopic = $"{ResourceNamePrefix}subscribing-to-a-base-event";

    public Task Cleanup() => Task.CompletedTask;
}
#pragma warning restore PS0018
