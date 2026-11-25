namespace NServiceBus.AcceptanceTests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using Faults;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.Iam.V1;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using NUnit.Framework;

/// <summary>
/// Runs against Google Cloud Pub/Sub, because the emulator has no IAM and so never forwards to a dead-letter topic.
/// See docs/decisions/2026-11-18-dead-letter-topic.md.
/// </summary>
public class When_subscription_has_dead_letter_topic : NServiceBusAcceptanceTest
{
    const int MaxDeliveryAttempts = 5;
    static readonly TimeSpan RolesTimeout = TimeSpan.FromMinutes(5);
    static readonly TimeSpan ForwardingWait = TimeSpan.FromSeconds(30);

    [Test, CancelAfter(600_000)]
    public async Task Should_move_failing_message_to_error_queue_before_pub_sub_forwards_it(CancellationToken cancellationToken = default)
    {
        var projectId = ConfigureEndpointGooglePubSubTransport.ProjectId;
        var prefix = ConfigureEndpointGooglePubSubTransport.ResourceNamePrefix;
        var inputId = prefix + Conventions.EndpointNamingConvention(typeof(Receiver));
        var errorQueueId = prefix + Conventions.EndpointNamingConvention(typeof(ErrorSpy));
        var deadLetterId = inputId + "-dead-letter";
        var controlId = inputId + "-control";

        var publisherAdmin = await PublisherServiceApiClient.CreateAsync(cancellationToken).ConfigureAwait(false);
        var subscriberAdmin = await SubscriberServiceApiClient.CreateAsync(cancellationToken).ConfigureAwait(false);
        var deadLetterTopic = TopicName.FromProjectTopic(projectId, deadLetterId);

        // Every resource the test creates, deleted afterward together with the role bindings on them.
        string[] resourceIds = [inputId, errorQueueId, deadLetterId, controlId];

        try
        {
            await CreateTopicAndSubscription(publisherAdmin, subscriberAdmin, projectId, deadLetterId, deadLetterPolicy: null, cancellationToken).ConfigureAwait(false);
            var policy = new DeadLetterPolicy { DeadLetterTopic = deadLetterTopic.ToString(), MaxDeliveryAttempts = MaxDeliveryAttempts };
            await CreateTopicAndSubscription(publisherAdmin, subscriberAdmin, projectId, inputId, policy, cancellationToken).ConfigureAwait(false);
            await CreateTopicAndSubscription(publisherAdmin, subscriberAdmin, projectId, controlId, policy, cancellationToken).ConfigureAwait(false);

            var serviceAgent = $"serviceAccount:service-{await GetProjectNumber(projectId, cancellationToken).ConfigureAwait(false)}@gcp-sa-pubsub.iam.gserviceaccount.com";
            await AddBinding(publisherAdmin.IAMPolicyClient, deadLetterTopic.ToString(), "roles/pubsub.publisher", serviceAgent, cancellationToken).ConfigureAwait(false);
            foreach (var subscriptionId in new[] { inputId, controlId })
            {
                await AddBinding(subscriberAdmin.IAMPolicyClient, SubscriptionName.FromProjectSubscription(projectId, subscriptionId).ToString(), "roles/pubsub.subscriber", serviceAgent, cancellationToken).ConfigureAwait(false);
            }

            var forwardedFrom = new ConcurrentBag<string>();

            // A message nacked on the control subscription shows that the roles are in effect,
            // so that the endpoint's message not being forwarded is meaningful.
            await ForwardControlMessage(publisherAdmin, subscriberAdmin, projectId, controlId, deadLetterId, forwardedFrom, cancellationToken).ConfigureAwait(false);

            var context = await Scenario.Define<Context>()
                .WithEndpoint<Receiver>(b => b
                    .When(session => session.SendLocal(new FailingMessage()))
                    .DoNotFailOnErrorMessages())
                .WithEndpoint<ErrorSpy>()
                .Run(cancellationToken).ConfigureAwait(false);

            // Pub/Sub forwards right after the attempt that reaches MaxDeliveryAttempts, so give it time to do so.
            await Task.Delay(ForwardingWait, cancellationToken).ConfigureAwait(false);
            await DrainDeadLetterSubscription(subscriberAdmin, projectId, deadLetterId, forwardedFrom, cancellationToken).ConfigureAwait(false);

            Assert.Multiple(() =>
            {
                Assert.That(context.HandlerInvocations, Is.EqualTo(MaxDeliveryAttempts), "With MaxDeliveryAttempts of 5, the message gets 4 immediate retries and no delayed retries");
                Assert.That(context.ErrorHeaders[FaultsHeaderKeys.FailedQ], Is.EqualTo(inputId));
                Assert.That(context.ErrorHeaders[FaultsHeaderKeys.ExceptionType], Is.EqualTo(typeof(SimulatedException).FullName));
                Assert.That(context.ErrorHeaders, Does.Not.ContainKey(Headers.DelayedRetries));
                Assert.That(forwardedFrom, Does.Contain(controlId), "The control message shows that Pub/Sub forwards with the roles granted");
                Assert.That(forwardedFrom, Does.Not.Contain(inputId));
            });
        }
        finally
        {
            // Not the test's token, so that a canceled test still deletes what it created.
            await DeleteResources(publisherAdmin, subscriberAdmin, projectId, resourceIds, CancellationToken.None).ConfigureAwait(false);
        }
    }

    static async Task CreateTopicAndSubscription(PublisherServiceApiClient publisherAdmin, SubscriberServiceApiClient subscriberAdmin, string projectId, string id, DeadLetterPolicy deadLetterPolicy, CancellationToken cancellationToken)
    {
        var topic = TopicName.FromProjectTopic(projectId, id);
        await publisherAdmin.CreateTopicAsync(topic, cancellationToken).ConfigureAwait(false);
        await subscriberAdmin.CreateSubscriptionAsync(new Subscription
        {
            SubscriptionName = SubscriptionName.FromProjectSubscription(projectId, id),
            TopicAsTopicName = topic,
            AckDeadlineSeconds = 10,
            DeadLetterPolicy = deadLetterPolicy
        }, cancellationToken).ConfigureAwait(false);
    }

    static async Task AddBinding(IAMPolicyClient iamPolicyClient, string resource, string role, string member, CancellationToken cancellationToken)
    {
        var policy = await iamPolicyClient.GetIamPolicyAsync(new GetIamPolicyRequest { Resource = resource }, cancellationToken).ConfigureAwait(false);
        policy.Bindings.Add(new Binding { Role = role, Members = { member } });
        await iamPolicyClient.SetIamPolicyAsync(new SetIamPolicyRequest { Resource = resource, Policy = policy }, cancellationToken).ConfigureAwait(false);
    }

    // Pub/Sub's service account is named after the project number, which the Resource Manager API returns.
    static async Task<string> GetProjectNumber(string projectId, CancellationToken cancellationToken)
    {
        var credential = (await GoogleCredential.GetApplicationDefaultAsync(cancellationToken).ConfigureAwait(false)).CreateScoped("https://www.googleapis.com/auth/cloud-platform");
        var token = await ((ITokenAccess)credential).GetAccessTokenForRequestAsync(cancellationToken: cancellationToken).ConfigureAwait(false);

        using var http = new HttpClient();
        using var request = new HttpRequestMessage(HttpMethod.Get, $"https://cloudresourcemanager.googleapis.com/v3/projects/{projectId}");
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using var response = await http.SendAsync(request, cancellationToken).ConfigureAwait(false);
        response.EnsureSuccessStatusCode();

        using var project = JsonDocument.Parse(await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false));
        return project.RootElement.GetProperty("name").GetString()!["projects/".Length..];
    }

    static async Task ForwardControlMessage(PublisherServiceApiClient publisherAdmin, SubscriberServiceApiClient subscriberAdmin, string projectId, string controlId, string deadLetterId, ConcurrentBag<string> forwardedFrom, CancellationToken cancellationToken)
    {
        await publisherAdmin.PublishAsync(TopicName.FromProjectTopic(projectId, controlId), [new PubsubMessage { Data = Google.Protobuf.ByteString.CopyFromUtf8("control") }], cancellationToken).ConfigureAwait(false);
        var control = SubscriptionName.FromProjectSubscription(projectId, controlId);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(RolesTimeout);

        while (!forwardedFrom.Contains(controlId))
        {
            Assert.That(timeout.IsCancellationRequested, Is.False, $"Pub/Sub did not forward the control message within {RolesTimeout}. Check that the roles granted to its service account are in effect.");

            var pulled = await subscriberAdmin.PullAsync(new PullRequest { SubscriptionAsSubscriptionName = control, MaxMessages = 10 }, cancellationToken).ConfigureAwait(false);
            if (pulled.ReceivedMessages.Count > 0)
            {
                await subscriberAdmin.ModifyAckDeadlineAsync(control, pulled.ReceivedMessages.Select(m => m.AckId), 0, cancellationToken).ConfigureAwait(false);
            }

            await DrainDeadLetterSubscription(subscriberAdmin, projectId, deadLetterId, forwardedFrom, cancellationToken).ConfigureAwait(false);
        }
    }

    static async Task DrainDeadLetterSubscription(SubscriberServiceApiClient subscriberAdmin, string projectId, string deadLetterId, ConcurrentBag<string> forwardedFrom, CancellationToken cancellationToken)
    {
        var deadLetter = SubscriptionName.FromProjectSubscription(projectId, deadLetterId);
        var pulled = await subscriberAdmin.PullAsync(new PullRequest { SubscriptionAsSubscriptionName = deadLetter, MaxMessages = 100 }, cancellationToken).ConfigureAwait(false);
        if (pulled.ReceivedMessages.Count == 0)
        {
            return;
        }

        foreach (var message in pulled.ReceivedMessages)
        {
            forwardedFrom.Add(message.Message.Attributes.GetValueOrDefault("CloudPubSubDeadLetterSourceSubscription", "unknown"));
        }

        await subscriberAdmin.AcknowledgeAsync(deadLetter, pulled.ReceivedMessages.Select(m => m.AckId), cancellationToken).ConfigureAwait(false);
    }

    static async Task DeleteResources(PublisherServiceApiClient publisherAdmin, SubscriberServiceApiClient subscriberAdmin, string projectId, IEnumerable<string> ids, CancellationToken cancellationToken)
    {
        foreach (var id in ids)
        {
            await IgnoreNotFound(token => subscriberAdmin.DeleteSubscriptionAsync(SubscriptionName.FromProjectSubscription(projectId, id), token), cancellationToken).ConfigureAwait(false);
            await IgnoreNotFound(token => publisherAdmin.DeleteTopicAsync(TopicName.FromProjectTopic(projectId, id), token), cancellationToken).ConfigureAwait(false);
        }
    }

    static async Task IgnoreNotFound(Func<CancellationToken, Task> delete, CancellationToken cancellationToken)
    {
        try
        {
            await delete(cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
        }
    }

    public class Context : ScenarioContext
    {
        int handlerInvocations;

        public int HandlerInvocations => handlerInvocations;

        public IReadOnlyDictionary<string, string> ErrorHeaders { get; set; } = new Dictionary<string, string>();

        public void CountInvocation() => Interlocked.Increment(ref handlerInvocations);
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        // Core's default policy, which the test template disables.
        public Receiver() => EndpointSetup<DefaultServer>(c =>
        {
            c.Recoverability()
                .Immediate(immediate => immediate.NumberOfRetries(5))
                .Delayed(delayed => delayed.NumberOfRetries(3).TimeIncrease(TimeSpan.FromSeconds(10)));
            c.SendFailedMessagesTo(Conventions.EndpointNamingConvention(typeof(ErrorSpy)));
        });

        [Handler]
        public class FailingHandler(Context testContext) : IHandleMessages<FailingMessage>
        {
            public Task Handle(FailingMessage message, IMessageHandlerContext context)
            {
                testContext.CountInvocation();
                throw new SimulatedException();
            }
        }
    }

    public class ErrorSpy : EndpointConfigurationBuilder
    {
        public ErrorSpy() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<FailingMessage>
        {
            public Task Handle(FailingMessage message, IMessageHandlerContext context)
            {
                testContext.ErrorHeaders = new Dictionary<string, string>(context.MessageHeaders);
                testContext.MarkAsCompleted();
                return Task.CompletedTask;
            }
        }
    }

    public class FailingMessage : IMessage;
}