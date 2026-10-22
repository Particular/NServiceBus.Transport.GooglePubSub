namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting.Support;

public partial class TestSuiteConstraints
{
    // Only None and ReceiveOnly are supported - see GooglePubSubTransport.GetSupportedTransactionModes.
    public bool SupportsDtc => false;

    public bool SupportsCrossQueueTransactions => false;

    public bool SupportsNativePubSub => true;

    // Delayed sends and saga timeouts are not supported yet.
    public bool SupportsDelayedDelivery => false;

    public bool SupportsOutbox => true;

    public bool SupportsPurgeOnStartup => false;

    public IConfigureEndpointTestExecution CreateTransportConfiguration() => new ConfigureEndpointGooglePubSubTransport();

    public IConfigureEndpointTestExecution CreatePersistenceConfiguration() => new ConfigureEndpointAcceptanceTestingPersistence();
}
