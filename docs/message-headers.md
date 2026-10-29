# Message headers

The dispatcher writes each NServiceBus header as a Pub/Sub message attribute with the same name and value. The receiver reads the attributes back as headers.

## Headers with empty values are dropped

Google Cloud Pub/Sub accepts an attribute with an empty value on publish, but does not deliver it. A header whose value is an empty string is therefore missing on the receiving side. Pub/Sub returns no error, and the transport does not log one.

Code that checks for a header with `ContainsKey` and sets it to an empty string does not work with this transport. Give such marker headers a non-empty value.

The Pub/Sub emulator delivers attributes with empty values. Only tests against Pub/Sub show the problem.

## Headers with null values are not sent

The dispatcher skips a header whose value is null, because a Pub/Sub attribute cannot hold null. The header is missing on the receiving side, as it is for an empty value. Core's header dictionary is typed as non-nullable, but a pipeline behavior can still set a value to null.
