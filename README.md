# Kafka client for Pharo

[![Pharo](https://img.shields.io/badge/Pharo-13--15-%23aac9ff.svg)](https://github.com/pharo-project/pharo)
[![CI](https://github.com/Gabriel-Darbord/pharo-kafka-client/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/Gabriel-Darbord/pharo-kafka-client/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Write records to [Apache Kafka](https://kafka.apache.org) and read them, from Pharo.

The client is written in Pharo only. It speaks the protocol of Kafka itself, and needs no
native library. Two options need one: TLS, and records that are packed with zstandard.

## Install

Load the project in Pharo 13, 14 or 15:

```smalltalk
Metacello new
	baseline: 'Kafka';
	repository: 'github://Gabriel-Darbord/pharo-kafka-client:main/src';
	load.
```

This loads the client and its tabs in the inspector. The groups `TLS`, `Zstandard`, `LZ4` and
`Snappy` add an option each, as in `load: #( 'default' 'TLS' )`.

You need a broker of Apache Kafka 4.0 or later. To try the client, start one with Docker:

```sh
docker run --rm -p 9092:9092 apache/kafka:4.4.0
```

## Example

```smalltalk
administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'greetings' partitions: 3.

producer := KafkaProducer on: 'localhost:9092'.
producer send: 'hello' to: 'greetings' key: 'pharo'.
producer flush.

consumer := KafkaConsumer on: 'localhost:9092' group: 'readers' topics: #( 'greetings' ).
record := consumer next.
record valueString. "=> 'hello'"
record keyString. "=> 'pharo'"

consumer close.
producer close.
administration deleteTopic: 'greetings'; close.
```

`next` waits for one record. To read for as long as the program lives, give a block:

```
consumer do: [ :record | Transcript crShow: record valueString ].
```

Inspect a topic to see its last records:

![The inspector on a topic, with the time, the place, the key and the value of its last records](docs/images/topic.png)

## What it does

- **Producer**: batches by size and time, the same partition for a key as the Java client,
  headers, and idempotent writes. A record that is sent again after a failure is written
  once. Transactions, also with the places of a consumer.
- **Compression**: gzip, and with an option zstandard, LZ4 and Snappy.
- **Consumer**: alone, from any place, or in a group that shares the partitions. Records are
  read at least once, or only when their transaction is committed. A group can read all topics
  that fit a pattern, and a consumer that restarts can get its partitions back.
- **Security**: TLS, client certificates, and passwords with PLAIN and SCRAM.
- **Administration**: list, create and delete topics, add partitions, read and change the
  settings of a topic, and see how far a group is behind.
- **In Pharo**: blocks and collections, tabs in the inspector, and a clean stop when the
  image quits.

The records are compared with those of the Java client and of a client that is made on
librdkafka. Brokers are killed while records are written.
[How it is checked](docs/checks.md) says what is proven, and how to repeat it.

## What it does not do

- It refuses brokers before Apache Kafka 4.0, with an error that names what is missing.
- It has no client for a schema registry. pharo-avro has one, and
  [Records in Avro](docs/avro.md) shows how to use it here.
- It has no Kafka Streams, no Kafka Connect, and no authentication with Kerberos or OAuth.
- The administration does not change access rights, nor the settings of brokers.

## Documentation

- [Write records](docs/producer.md): what is confirmed, keys and partitions, compression,
  transactions.
- [Read records](docs/consumer.md): places, groups, what can come twice.
- [Security](docs/security.md): TLS and passwords.
- [Administration](docs/administration.md): topics, their settings, and groups.
- [In the image](docs/in-pharo.md): the inspector, blocks and collections, to save and quit.
- [Records in Avro](docs/avro.md): with pharo-avro and a schema registry.
- [How it is checked](docs/checks.md): the other clients, the failures, the faults.
- [Speed and memory](docs/speed.md): next to the Java client.
- [Development](docs/development.md): the packages, the generated messages, the tests.
- [Changelog](CHANGELOG.md)

## Others

[pharo-Kafka](https://github.com/tatut/pharo-Kafka) calls the C library librdkafka. It has the
configuration of a client today, and no records.

## Licence

This project has the [MIT](LICENSE) licence. The descriptions of the messages in `protocol/`
come from Apache Kafka and have the [Apache License 2.0](protocol/LICENSE), and so do the
comments of the accessors that are made from them.
[protocol/README.md](protocol/README.md) says where each file comes from.

Apache Kafka is a trademark of the Apache Software Foundation, which has no part in this
project.
