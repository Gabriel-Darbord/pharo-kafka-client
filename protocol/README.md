# The descriptions of the protocol

The files in `messages` come from
[Apache Kafka 4.4.0](https://github.com/apache/kafka/tree/4.4.0/clients/src/main/resources/common/message).
They are not changed. Only the messages that this client needs are here.

`errors.json` holds the errors that a broker can answer. The program `errors` of
[`checks/java`](../checks/java) made it from the class `Errors` of `kafka-clients` 4.4.0.

Both are under the [Apache License 2.0](LICENSE), see also [NOTICE](NOTICE). So are the comments of the
accessors in the package `Kafka-Messages`, because they are taken from these files. The rest of the
repository is under the MIT licence.

## Make the classes again

The package `Kafka-Messages` is made from these files:

```
KafkaCodeGenerator ofRepository install
```

The same files always give the same classes. A test compares them with the package, so a change by hand
is found.

To add a message, copy its file from the same version of Apache Kafka into `messages`, then make the
classes again.
