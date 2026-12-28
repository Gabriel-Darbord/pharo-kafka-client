# How it is checked

A client that reads what it wrote itself proves little: a fault can be on both sides. So the
other side is another program wherever that is possible.

| Tests | What they need | What they prove |
| --- | --- | --- |
| `Kafka-Tests`, `Kafka-Inspector-Tests` | nothing | each part by itself, against a broker that is played in Pharo and can answer wrongly |
| `Kafka-Compression-Tests` | the library of zstandard | records that are packed with zstandard, LZ4 and Snappy |
| `Kafka-Broker-Tests` | Docker | each kind of client with a real broker, TLS, passwords, and the examples of these pages, also with a schema registry |
| `Kafka-Broker-Checks` | Docker, and some minutes | the long checks below |

GitHub runs the first three on each version of Pharo, and the last one on Pharo 14.

## The bytes

`KafkaJavaExchangeTest` exchanges files with the classes of the official client
(`kafka-clients` 4.4.0). Java makes 200 random values for each message in each version, with
fields left empty and with tagged fields that nobody knows. Pharo reads the bytes, and must
find the same values. Then Pharo makes the values, and Java reads them and writes them again:
both must give the same bytes.

It does the same with batches of records. Without compression, the bytes are equal. With
compression they are not, because two programs that compress seldom make the same choices.
The records are equal.

Java also chooses the partition of 10,000 random keys, and Pharo has to choose the same ones.

A small part of these files is in `checks/samples`, and the tests without a broker read it.

## Other clients

`KafkaOtherClientsTest` sends 100,000 random records through a broker, with random keys,
headers, sizes up to 100,000 characters, and values that are `nil`:

| Written by | Read by |
| --- | --- |
| Pharo | the console consumer of Java, confluent-kafka for Python (librdkafka), and Pharo |
| the console producer of Java | Pharo |
| confluent-kafka | Pharo |

Each writer uses all five settings of the compression, one after the other: none, gzip,
zstandard, LZ4 and Snappy. Java puts Snappy in a frame, and librdkafka does not.

Each record must have the same partition, offset, time, key, value and headers for all of
them. The console producer cannot say where a record went. So there, the partition of each
key must be the one that Pharo chooses, and the order in each partition must be kept.

## Failures

- `KafkaRestartedBrokerTest` writes records in several processes, while the broker is
  restarted twenty times: ten times it is killed, ten times it is told to stop. Each record
  that was confirmed must be on the topic once, and in order. The tools of Java read and count
  them.
- `KafkaKilledBrokerTest` does it with three brokers. One is killed, and does not come back
  while records are written.
- `KafkaUncleanLeaderTest` has a broker elected that lacks the last ten records, and writes
  others in their place. Consumers in Pharo and in Java have read them. Both must name the same
  offset as the place of the cut, and go on with the same record.
- `KafkaPausedBrokerTest` asks an old leader that does not know the new one, because the other
  brokers are paused. No log was cut, so the consumer must wait and go on at its place.
- `KafkaMixedGroupTest` reads one topic with consumers in Pharo and in Java, with the new
  protocol of groups and with the classic one. They come, leave, and are killed. Each record
  must be read. One may be read twice only as [Read records](consumer.md#which-records-can-come-twice)
  says it.
- `KafkaSharedGroupTest` has groups of three consumers: all in Java, or in Pharo and in Java. One
  that lasts is closed and comes back, or is killed, and must get the same partitions, while the
  others keep theirs. A group with a pattern must also share the topics that are created later.
  The mixed group must share the partitions like the group in Java only.

The tests without a broker cover what cannot be made to happen in a real one: an answer that
is cut short, a wrong checksum at each place, and a length of 2 GB. Each must be an error with
a clear text, and no memory is taken for a length that the bytes do not have. A batch that says
it is larger than the consumer allows is refused before it is unpacked.

## Do the tests find a fault?

Seven faults were planted in the code, one after the other, and the tests without a broker
were run. All were found:

| Fault | Tests that failed |
| --- | --- |
| The last bytes of a key do not count for its partition | 2 |
| The hash of a key keeps its sign | 1 |
| A tagged field that nobody knows is dropped | 2 |
| Tagged fields are not sorted | 2 |
| A tagged field has the number of its neighbour | 4 |
| The committed offset is one too high | 11 |
| The committed offset is one too low | 11 |

## Repeat it

Load the group `Broker-Checks` of the baseline from a clone of the repository, start Docker,
and run the package `Kafka-Broker-Checks`. The containers are started and removed by
[pharo-testcontainers](https://github.com/Gabriel-Darbord/pharo-testcontainers).
