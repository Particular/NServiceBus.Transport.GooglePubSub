namespace NServiceBus.AcceptanceTests;

using System;
using System.IO.Hashing;
using System.Text;
using System.Threading.Tasks;
using AcceptanceTesting.Customization;
using AcceptanceTesting.Support;
using global::Transport.GooglePubSub;
using Google.Api.Gax;
using NUnit.Framework;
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

    // Per CI job (matrix leg + run), shared by every fixture running in that job.
    static readonly string JobPrefix = Environment.GetEnvironmentVariable("PUBSUB_TEST_PREFIX");

    public Task Configure(string endpointName, EndpointConfiguration configuration, RunSettings settings, PublisherMetadata publisherMetadata)
    {
        if (string.IsNullOrEmpty(ProjectId))
        {
            throw new InvalidOperationException("envvar GOOGLE_CLOUD_PROJECT not set");
        }

        var resourceNamePrefix = FixturePrefix();

        // Opts in to PUBSUB_EMULATOR_HOST, since a local/CI run may point these tests at the emulator.
        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = ProjectId, ResourceNamePrefix = resourceNamePrefix, EmulatorDetection = EmulatorDetection.EmulatorOrProduction });

        ApplyMappingsToSupportMultipleInheritance(endpointName, transport.Topology, resourceNamePrefix);

        configuration.UseTransport(transport);

        return Task.CompletedTask;
    }

    // Fixtures run concurrently (see AssemblyInfo.cs), and the shared acceptance-test scenarios reuse
    // endpoint class names like "Subscriber"/"Publisher" across many of them, so two fixtures running
    // at once can otherwise ask for the same native resource names. Giving every fixture its own
    // prefix segment - a stable hash of the currently-running fixture's class name, nested under the
    // job's prefix - isolates them while they still share one Pub/Sub project. Computed fresh on
    // every call rather than cached, because it must reflect whichever fixture is currently running.
    // See docs/decisions/2026-11-30-ci-parallelism.md.
    public static string FixturePrefix() => $"{JobPrefix}f{FixtureToken()}-";

    static string FixtureToken()
    {
        var className = TestContext.CurrentContext.Test.ClassName;
        if (string.IsNullOrEmpty(className))
        {
            throw new InvalidOperationException("Resource names depend on the running fixture and can only be resolved while a test is running.");
        }

        return XxHash32.HashToUInt32(Encoding.UTF8.GetBytes(className)).ToString("x8");
    }

    // Topics are per concrete event type, so a subscriber to a base class or interface needs a mapping. See docs/topology.md.
    static void ApplyMappingsToSupportMultipleInheritance(string endpointName, PubSubEventTopology topology, string resourceNamePrefix)
    {
        if (endpointName == Conventions.EndpointNamingConvention(typeof(MultiSubscribeToPolymorphicEvent.Subscriber)))
        {
            topology.SubscribeTo<MultiSubscribeToPolymorphicEvent.IMyEvent, MultiSubscribeToPolymorphicEvent.MyEvent1>();
            topology.SubscribeTo<MultiSubscribeToPolymorphicEvent.IMyEvent, MultiSubscribeToPolymorphicEvent.MyEvent2>();
        }

        // The publisher also publishes IBaseEvent directly, so both types must go to the topic the subscriber listens on.
        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_subscribing_to_a_base_event.Publisher)))
        {
            topology.PublishTo<When_subscribing_to_a_base_event.SpecificEvent>(BaseEventTopic(resourceNamePrefix));
            topology.PublishTo<When_subscribing_to_a_base_event.IBaseEvent>(BaseEventTopic(resourceNamePrefix));
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_subscribing_to_a_base_event.GeneralSubscriber)))
        {
            topology.SubscribeTo<When_subscribing_to_a_base_event.IBaseEvent>(BaseEventTopic(resourceNamePrefix));
        }

        // These publish an interface type directly, which goes to the interface's own default topic.
        // Publishing an unmapped interface throws, so each publisher declares it.
        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing_an_interface.Publisher)))
        {
            topology.Publishes<When_publishing_an_interface.IMyEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing_an_interface_with_unobtrusive.Publisher)))
        {
            topology.Publishes<When_publishing_an_interface_with_unobtrusive.IMyEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_publishing_pre_created_interface.Publisher)))
        {
            topology.Publishes<When_publishing_pre_created_interface.IMyEvent>();
        }

        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_started_by_base_event_from_other_saga.Publisher)))
        {
            topology.Publishes<When_started_by_base_event_from_other_saga.ISomethingHappenedEvent>();
        }

        // Publishes the base interface that no endpoint subscribes to, and expects it not to be delivered.
        if (endpointName == Conventions.EndpointNamingConvention(typeof(When_subscribing_to_a_derived_event.Publisher)))
        {
            topology.Publishes<When_subscribing_to_a_derived_event.IBaseEvent>();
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

    // Topic IDs passed to PublishTo/SubscribeTo bypass ResourceNamePrefix, so prefix explicitly - with
    // the current fixture's own prefix, not a fixed one, to keep concurrent fixtures apart too.
    static string BaseEventTopic(string resourceNamePrefix) => $"{resourceNamePrefix}subscribing-to-a-base-event";

    public Task Cleanup() => Task.CompletedTask;
}
#pragma warning restore PS0018