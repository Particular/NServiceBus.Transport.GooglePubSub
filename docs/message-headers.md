# Message headers

The dispatcher writes each NServiceBus header as a Pub/Sub message attribute with the same name and value. The receiver reads the attributes back as headers.

## Headers with empty values are dropped

Google Cloud Pub/Sub accepts an attribute with an empty value on publish, but does not deliver it. A header whose value is an empty string is therefore missing on the receiving side. Pub/Sub returns no error, and the transport does not log one.

Code that checks for a header with `ContainsKey` and sets it to an empty string does not work with this transport. Give such marker headers a non-empty value.

The Pub/Sub emulator delivers attributes with empty values. Only tests against Pub/Sub show the problem.

The transport test `When_sending_header_with_empty_value` asserts this behavior against Pub/Sub. It fails if Pub/Sub starts delivering empty attributes, which would make this caveat obsolete.

The shared transport test `When_failure_happens_after_isolated_send` in `NServiceBus.TransportTests.Sources` 10.2.x marks its message with an empty header. The test project replaces it with a local copy that uses a non-empty value, until [Particular/NServiceBus#7999](https://github.com/Particular/NServiceBus/pull/7999) ships in 10.3.0.

[Particular/NServiceBus.Transport.GooglePubSub#26](https://github.com/Particular/NServiceBus.Transport.GooglePubSub/pull/26) proposed preserving empty values by listing their names in a reserved attribute. It was closed in favor of changing the shared tests and documenting this caveat.
