using NServiceBus.Transport.GooglePubSub.LoadTests;

using var cancellation = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cancellation.Cancel();
};

var options = LoadTestOptions.Parse(args);
var prefix = $"lt{DateTime.UtcNow:MMddHHmmss}-";

Console.WriteLine($"Load test: {options.Mode}, project {options.ProjectId}, {options.ExpectedMessages:N0} messages" +
    (options.Mode == LoadMode.Steady ? $" at {options.Rate}/s for {options.DurationSeconds} s" : "") +
    (options.FailurePercent > 0 ? $", {options.FailurePercent}% fail once" : ""));

var passed = false;

try
{
    var result = await new LoadRun(options, prefix).Execute(cancellation.Token).ConfigureAwait(false);
    passed = await Report.Write(result).ConfigureAwait(false);
}
finally
{
    if (!options.KeepResources)
    {
        await ResourceCleanup.DeleteWithPrefix(options.ProjectId, prefix).ConfigureAwait(false);
    }
}

return passed ? 0 : 1;
