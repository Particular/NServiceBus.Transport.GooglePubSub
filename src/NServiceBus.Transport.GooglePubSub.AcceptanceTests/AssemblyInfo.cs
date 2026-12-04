using NUnit.Framework;

// Fixtures run concurrently; tests within a fixture stay sequential. Safe because
// ConfigureEndpointGooglePubSubTransport gives every fixture its own resource-name prefix - see
// docs/testing.md.
[assembly: Parallelizable(ParallelScope.Fixtures)]
