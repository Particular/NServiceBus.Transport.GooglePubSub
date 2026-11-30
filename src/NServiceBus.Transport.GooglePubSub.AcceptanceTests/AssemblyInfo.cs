using NUnit.Framework;

// Fixtures run concurrently; tests within a fixture stay sequential. Safe because
// ConfigureEndpointGooglePubSubTransport gives every fixture its own resource-name prefix - see
// docs/decisions/2026-11-30-ci-parallelism.md.
[assembly: Parallelizable(ParallelScope.Fixtures)]
