# Trimming and Native AOT

The transport is not marked compatible with trimming or Native AOT. The project sets `EnableTrimAnalyzer` and `EnableAotAnalyzer` instead of `IsAotCompatible`, following the [NServiceBus guidance for downstream components](https://github.com/Particular/NServiceBus/blob/master/docs/trimming-and-aot.md#guidance-for-downstream-components). Release builds treat warnings as errors, so the transport's own code cannot add unannotated reflection or dynamic code.

## Why the transport is not marked compatible

A trimmed publish of an endpoint that roots `NServiceBus.Transport.GooglePubSub` reports warnings in referenced assemblies. The transport's own assembly reports none. The transport cannot fix or annotate the remaining warnings:

- `Google.Api.Gax.Grpc` calls `MakeGenericMethod` in `GrpcCoreAdapter` and reads enum fields through reflection in `ProtobufUtilities`.
- `Google.Apis` serializes with Newtonsoft.Json, which requires unreferenced code.
- `NServiceBus` 10.2.9, the version the transport references, reports warnings in `Host`, `RegisterStepExtensions`, and `RegisterStep`.

Native AOT publishing was not checked, because the trimmed publish already rules out the compatibility claim.

## How to recheck

1. Create a console endpoint that calls `UseTransport(new GooglePubSubTransport())`.
2. Reference the transport project and add `<TrimmerRootAssembly Include="NServiceBus.Transport.GooglePubSub" />`.
3. Set `<TrimmerSingleWarn>false</TrimmerSingleWarn>` and `<VerifyReferenceAotCompatibility>true</VerifyReferenceAotCompatibility>`.
4. Run `dotnet publish -c Release -r <rid> -p:PublishTrimmed=true`.
5. Run the same publish with `-p:PublishAot=true`.

When neither publish reports warnings outside code that annotated transport APIs reach, replace the two analyzer properties with `IsAotCompatible` and run both publish checks in CI.
