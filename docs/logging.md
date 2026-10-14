# Logging

The transport writes its own log entries through `Microsoft.Extensions.Logging`, following the NServiceBus [logging guidance](https://github.com/Particular/NServiceBus/blob/master/docs/logging.md). It does not use `NServiceBus.Logging.LogManager`.

## Where the logger comes from

`GooglePubSubTransportInfrastructure` resolves `ILoggerFactory` from `HostSettings.ServiceProvider` and creates an `ILogger<T>` for each component that logs. Inside an NServiceBus endpoint, Core always registers `ILoggerFactory`, so entries reach the providers that the host configured.

In raw mode, the host may supply no service provider, or one without `ILoggerFactory`. The transport then uses `NullLoggerFactory` and writes no log entries. The transport does not call `AddLogging`, because the host owns the logging configuration.

Log messages are defined with `[LoggerMessage]` source generation and named placeholders.

## Effect on the transport tests

The shared transport tests in `NServiceBus.TransportTests.Sources` create `HostSettings` without a service provider and capture log entries through `LogManager.UseFactory`. The transport therefore logs to `NullLoggerFactory` during these tests, and the test logger factory never receives its entries.

As a result, the assertion in `When_on_error_throws` that the transport logs nothing above `Info` always passes for this transport. It is a false positive: it does not detect transport warnings or errors. This is accepted. Cover transport log output with unit tests in `NServiceBus.Transport.GooglePubSub.Tests` instead.

The false positive goes away once [Particular/NServiceBus#7038](https://github.com/Particular/NServiceBus/issues/7038), which obsoletes `NServiceBus.Logging` in favor of `Microsoft.Extensions.Logging`, is done and released. When this repository references a `NServiceBus.TransportTests.Sources` version that includes it, the shared tests see transport log output and this section no longer applies.
