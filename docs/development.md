# Development

## The packages

| Package | What is in it |
| --- | --- |
| `Kafka-Protocol` | the types of the protocol: numbers, strings, lists, tagged fields. How a field is read and written |
| `Kafka-Messages` | one class for each message and each structure in it. It is generated: never change it by hand |
| `Kafka` | connections, the metadata of a cluster, batches of records, producer, consumer, security, administration |
| `Kafka-Inspector` | the tabs of the inspector |
| `Kafka-Zstandard`, `Kafka-LZ4`, `Kafka-Snappy`, `Kafka-TLS` | one option each, which needs another project |
| `Kafka-Generator` | reads `protocol/messages` and writes `Kafka-Messages` |
| `Kafka-Checks` | exchanges files with the Java programs, and measures the speed |
| `Kafka-Tests`, `Kafka-Inspector-Tests`, `Kafka-Compression-Tests`, `Kafka-Broker-Tests`, `Kafka-Broker-Checks` | see [How it is checked](checks.md) |

The comment of `BaselineOfKafka` has the groups. The packages that end in an option register
themselves: `KafkaCodec` asks its subclasses, and `useTLS` looks for the class `KafkaTLS`.

## How the parts work together

- A `KafkaConnection` is one socket. It has a process that reads the answers, so several
  requests can be on the way. At the start it asks which versions the broker knows, and takes
  the highest one that both know.
- A `KafkaCluster` has a connection for each broker, and knows which broker leads which
  partition. It asks again when an answer says that this has changed. `retry:` repeats what
  can succeed later, with a pause that grows, until `retryTimeout:`.
- A producer has a `KafkaSender`, with the batches of each partition and one process that
  sends them. Five batches of a partition can be on the way, and the broker keeps their order
  by their numbers.
- A consumer has a `KafkaGroupMember` when it is in a group. A process in it tells the
  coordinator that it lives, and hears which partitions it has.
- `KafkaOpenClients` closes the clients when the image quits.

## The messages

The descriptions in `protocol/messages` are those of Apache Kafka 4.4.0.
[protocol/README.md](../protocol/README.md) says how to add one and how to make the classes
again. A test makes them and compares them with the package.

Two messages are there and nobody sends them: `AddPartitionsToTxn` and `AddOffsetsToTxn`. With
`transaction.version` 2 the broker does this by itself, when records or offsets come.

## Tests

The tests without a broker play the broker with `KafkaFakeBroker`. They find the files of the
repository through `KafkaRepository`, so load the project from a clone.

Three things can make the tests with a broker fail that are no fault of the client: Docker is
not running, a container cannot be downloaded, or the computer is very busy.

## Choices

These choices are not visible in the code:

- **A log that was cut is noticed before the next question, not in its answer.** The protocol
  can also say it in the answer to a fetch. The Java client does not use this in its consumer.
  Like it, this client asks a new leader first (`KafkaConsumer>>checkPlaces`).
- **A member that lasts waits for its name after a crash.** The broker refuses the name until
  the session timeout of the dead member is over. The Java client then fails, and a script has to
  start it again. This client tries again itself, until `retryTimeout:`.
- **Each fetch names all its partitions.** The protocol has sessions that save this. They
  matter with thousands of partitions, and they are one more thing that can be out of step.
- **LZ4 has its own compressor.** pharo-lz4-tools reads everything, but its compressor makes
  some blocks that other programs refuse. `KafkaLZ4Compressor` corrects that. The comment of
  the class says what is wrong.
- **Snappy has a frame that is only in Kafka.** pharo-compression reads and writes the blocks.
  `KafkaSnappyCodec` puts them in the frame of the Java client, and its comment describes it.
