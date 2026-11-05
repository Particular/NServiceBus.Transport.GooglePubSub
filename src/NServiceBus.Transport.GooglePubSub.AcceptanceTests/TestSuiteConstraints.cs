namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting.Support;

public partial class TestSuiteConstraints
{
    // Only None and ReceiveOnly are supported - see GooglePubSubTransport.GetSupportedTransactionModes.
    public bool SupportsDtc => false;

    public bool SupportsCrossQueueTransactions => false;

    public bool SupportsNativePubSub => true;

    // Enables the delayed retry tests. The project file excludes the delayed send and saga timeout tests, which the transport does not support.
    public bool SupportsDelayedDelivery => true;

    public bool SupportsOutbox => true;

    public bool SupportsPurgeOnStartup => false;

    public IConfigureEndpointTestExecution CreateTransportConfiguration() => new ConfigureEndpointGooglePubSubTransport();

    public IConfigureEndpointTestExecution CreatePersistenceConfiguration() => new ConfigureEndpointAcceptanceTestingPersistence();
}