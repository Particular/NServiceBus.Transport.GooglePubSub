namespace NServiceBus.Transport.GooglePubSub;

using System;
using NServiceBus.Transport;

static class DelayedDeliveryNotSupported
{
    public static void ThrowIfRequested(DispatchProperties dispatchProperties, string messageId)
    {
        if (dispatchProperties.DelayDeliveryWith is not null || dispatchProperties.DoNotDeliverBefore is not null)
        {
            throw new NotSupportedException(
                $"The Google Pub/Sub transport does not support delayed delivery yet, which includes saga timeouts. Remove the requested delay for message '{messageId}'.");
        }
    }
}