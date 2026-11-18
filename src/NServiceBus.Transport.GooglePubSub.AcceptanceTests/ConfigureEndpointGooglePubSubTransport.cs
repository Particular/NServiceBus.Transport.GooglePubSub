namespace NServiceBus.AcceptanceTests;

using System;
using System.Threading.Tasks;
using AcceptanceTesting.Customization;
using AcceptanceTesting.Support;
using global::Transport.GooglePubSub;
using Routing;
using Routing.NativePublishSubscribe;
using Sagas;
using Versioning;

// Overrides IConfigureEndpointTestExecution's fixed signatures, which the shared acceptance-testing
// package defines without a CancellationToken parameter.
#pragma warning disable PS0018
public class ConfigureEndpointGooglePubSubTransport : IConfigureEndpointTestExecution
{
    public static readonly string ProjectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT");
    public static readonly string ResourceNamePrefix = Environment.GetEnvironmentVariable("PUBSUB_TEST_PREFIX");

    public Task Configure(string endpointName, EndpointConfiguration configuration, RunSettings settings, PublisherMetadata publisherMetadata)
    {
        if (string.IsNullOrEmpty(ProjectId))
        {
            throw new InvalidOperationException("envvar GOOGLE_CLOUD_PROJECT not set");
        }

        // The regional endpoint measurably speeds up topic/subscription provisioning compared to the
        // global default. See docs/decisions/2026-10-15-shared-service-endpoint.md.
        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = ProjectId, ResourceNamePrefix = ResourceNamePrefix, ServiceEndpoint = "us-central1-pubsub.googleapis.com" });

        ApplyMappingsToSupportMultipleInheritance(endpointName, transport.Topology);

        configuration.UseTransport(transport);

        return Task.CompletedTask;
    }

    // Topics are per concrete event type, so a subscriber to a base class or interface needs a mapping. See docs/topology.md.
    static void ApplyMappingsToSupportMultipleInheritance(string endpointName, PubSubEventTopology topology)
    {
        if (endpointName == Conventions.EndpointNamingConvention(typeof(MultiSubscribeToPolymorphicEvent.Subscriber)))
        {
            topology.SubscribeTo<MultiSubscribeToPolymorphicEvent.IMyEvent, MultiSubscribeToPolymorphicEvent.MyEvent1>();
            topology.SubscribeTo<MultiSubscribeToPolymorphicEvent.IMyEvent, MultiSubscribeToPolymorphicEvent.MyEvent2>();
        }

        // The publisher also publishes IBaseEvent directly, so both types must go to the topic the subscriber listens on.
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