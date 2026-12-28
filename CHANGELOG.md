# Changelog

## Unreleased

- The messages of the protocol, generated from the descriptions of Apache Kafka 4.4.0.
- A producer that writes each record once and in order, with batches, keys, headers, and
  compression with gzip, zstandard, LZ4 and Snappy.
- Transactions, also with the offsets of a consumer.
- A consumer that reads from any place, alone or in a group (KIP-848).
- A consumer notices when a log was cut after an unclean election, and goes on at the cut, or
  signals `KafkaTruncatedLog` with `startsAt: #error`.
- Members of a group that last (`group.instance.id`): a consumer that restarts gets its
  partitions back.
- Groups that read all topics that fit a pattern, also those that are created later.
- TLS, client certificates, and passwords with PLAIN and SCRAM.
- An administration that lists, creates and deletes topics, adds partitions, reads and changes
  the settings of topics, and shows how far groups are behind.
- Tabs in the inspector for topics, groups and records.
- Producers and consumers finish their work when the image quits.
- The page about Avro shows the way through a schema registry, with pharo-avro.
