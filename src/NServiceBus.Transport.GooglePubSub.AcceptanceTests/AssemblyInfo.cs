using NUnit.Framework;

[assembly: Parallelizable(ParallelScope.Fixtures)]
// Each fixture's endpoints provision Pub/Sub topics/subscriptions against one shared GCP project
// (see docs/topology.md: creation can take up to ~10s to propagate). Running fixtures concurrently
// multiplies that contention - on top of the two CI matrix jobs (Windows, Linux) already running at
// the same time against that project - and pushed several tests past ScenarioRunner's fixed 90s
// timeout even though they complete in seconds in isolation. Serialize here as an experiment; raise
// this if it doesn't fully resolve the timeouts, or back off if it does and CI time matters more.
[assembly: LevelOfParallelism(1)]
