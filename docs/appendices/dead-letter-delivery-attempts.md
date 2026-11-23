# Dead-letter delivery attempt measurements

[Honor a dead-letter topic configured on a subscription](../decisions/2026-11-18-dead-letter-topic.md) and [Move messages the receiver cannot read](../decisions/2026-11-18-unreadable-messages.md) rely on how Pub/Sub counts `delivery_attempt` and when it forwards a message to the dead-letter topic.

Measurements were taken against real Google Cloud Pub/Sub on November 23, 2026.

## Method

The experiment used the Pub/Sub REST API with unary `Pull`, `ModifyAckDeadline`, and `Acknowledge`. It did not use `StreamingPull`, which the transport receives with. One subscriber pulled from the subscription at a time.

The source subscription had a 10-second ack deadline and a dead-letter policy with `MaxDeliveryAttempts` of 5. A second subscription was attached to the dead-letter topic. Pub/Sub's service account had `roles/pubsub.serviceAgent` on the project and no other roles.

1. Without dead-letter roles: publish one message, then pull and nack it eight times.
2. Grant the service account `roles/pubsub.publisher` on the dead-letter topic and `roles/pubsub.subscriber` on the source subscription, and wait 120 seconds.
3. Publish one message and complete each delivery differently, as listed under Results.
4. Publish five messages and nack each delivery until Pub/Sub stops delivering them.

## Results

Without dead-letter roles, `delivery_attempt` on eight consecutive deliveries was 1, 2, 3, 1, 5, 6, 7, 8. Pub/Sub counted the attempts and kept delivering the message past `MaxDeliveryAttempts`, and the dead-letter subscription received nothing. The fourth delivery reported 1.

With the roles granted, one message was completed as follows:

| Delivery | How the previous delivery was completed | `delivery_attempt` |
|---|---|---|
| 1 | Published | 1 |
| 2 | Ack deadline extended to 20 seconds three times over about 24 seconds, then nacked | 2 |
| 3 | Ack deadline set to 15 seconds, as a delayed retry does; redelivered after 15.7 seconds | 3 |
| 4 | 10-second subscription ack deadline left to expire | 4 |
| 5 | Nacked | 5 |

After the nack on delivery 5, Pub/Sub did not deliver the message again. The dead-letter subscription received it with a new message ID and these attributes:

- `CloudPubSubDeadLetterSourceDeliveryCount`: `5`
- `CloudPubSubDeadLetterSourceSubscription`: the source subscription ID
- `CloudPubSubDeadLetterSourceSubscriptionProject`: the project ID
- `CloudPubSubDeadLetterSourceTopicPublishTime`: the original publish time

Each of the five messages in step 4 reported `delivery_attempt` 1, 2, 3, 4, 5, and Pub/Sub forwarded each of them with `CloudPubSubDeadLetterSourceDeliveryCount` of 5.

## Findings

- A nack, an ack deadline that expires, and a delayed retry each add one attempt. Extending the ack deadline adds none.
- With the roles, Pub/Sub forwarded a message after the delivery whose `delivery_attempt` equaled `MaxDeliveryAttempts`, in all six messages measured.
- Without the roles, `delivery_attempt` is not 0. It exceeds `MaxDeliveryAttempts`, and Pub/Sub does not forward the message. A `delivery_attempt` above `MaxDeliveryAttempts` is therefore a sign that forwarding does not work.
- The count can drop back, as on the fourth delivery without the roles, with one active subscriber.

Each scenario ran once or twice in one project. The results are not repeated under concurrency, with several subscribers, or with `StreamingPull`.
