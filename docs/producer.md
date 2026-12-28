# Write records

```smalltalk
administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'letters' partitions: 3.

producer := KafkaProducer on: 'localhost:9092'.
1 to: 3 do: [ :each | producer send: 'letter ' , each printString to: 'letters' key: 'ana' ].
producer flush.
```

`send:to:` and `send:to:key:` do not wait. They put the record in a batch, and a process in
the background sends the batches. So a program can send many records while the first are on
their way. `flush` waits until all of them are confirmed, and signals the first error.

Keys and values are strings, bytes or `nil`. A string is written in UTF-8. For other objects,
set `keyEncoder:` and `valueEncoder:`. Each is a block that answers a string, bytes or `nil`.
[Records in Avro](avro.md) has an example.

Several processes can use one producer. One for the whole program is the usual way.

## What became of a record

Each `send` answers a `KafkaDelivery`:

```smalltalk
delivery := producer send: 'one more' to: 'letters' key: 'ana'.
delivery offset. "=> 3"
delivery isDone. "=> true"
```

`wait` and `offset` wait for the broker. `isDone`, `isFailed` and `error` do not. To wait for
each record before the next one is slow, because a batch then holds one record.

**When nobody asks, nobody is told.** A record can fail when no broker answers for
`deliveryTimeout`, or when it is larger than the broker allows. Then its delivery has the
error, and the next `flush` or `close` signals it.

## Headers, time and partition

A `KafkaRecord` says more than a key and a value:

```smalltalk
record := (KafkaRecord to: 'letters' value: 'with a header')
	key: 'ana';
	headerAt: 'language' put: 'en';
	time: DateAndTime now;
	yourself.
producer sendRecord: record.
producer flush.
```

`partition:` chooses the partition by hand.

## Which partition

- **With a key**: the hash of the key chooses. It is the hash of the Java client (murmur2). So
  records of the same key go to the same partition, in their order, whatever client writes
  them. Clients on librdkafka use another hash by default. Their setting
  `partitioner=murmur2_random` makes them agree with Java and with Pharo.
- **Without a key**: one partition gets a whole batch, then another one is chosen at random.

The number of partitions is part of the choice. When a topic gets more of them, a key may
move.

## Once, and in order

A producer is *idempotent*: each batch has a number, and the broker knows the last ones. When
an answer is lost, the producer sends the batch again, and the broker writes it once. The
order in a partition stays as it was sent.

This holds for one producer, as long as it lives. When a program ends and starts again, the
broker cannot know that it sends the same record as before. Transactions are for that.

`acks:` says who confirms a record:

| Value | The record is confirmed when | Idempotent |
| --- | --- | --- |
| `#all` (default) | all brokers have it that are up to date with the leader | yes |
| `1` | the leader has it. It is lost when the leader dies then | no |
| `0` | never. It is sent, and nobody answers | no |

With `#all`, the setting `min.insync.replicas` of the topic says how many brokers that must be.

## Batches and compression

Set these before the first record:

| Message | Default | Meaning |
| --- | --- | --- |
| `linger:` | 5 milliseconds | how long a batch waits for more records |
| `batchSize:` | 16 KB | a batch of this size goes at once |
| `bufferSize:` | 32 MB | when so much waits for an answer, `send` waits, and all batches go at once |
| `deliveryTimeout:` | 2 minutes | after this time a record has failed |
| `compression:` | `#none` | `#gzip`, `#snappy`, `#lz4` or `#zstd` |

The defaults are those of the Java client. `#gzip` needs nothing else. The others need a
group of the baseline: `Snappy`, `LZ4` or `Zstandard`. A consumer needs the same group to read
such records. Without it, the error names the group.

Snappy is written in the frame that the Java client uses. It is read with this frame, and also
without it, as librdkafka writes it.

## Transactions

The records of a transaction are all visible, or none:

```smalltalk
bank := KafkaProducer on: 'localhost:9092'.
bank transactionalId: 'bank-1'.
bank inTransaction: [
	bank send: 'minus 10' to: 'letters' key: 'ana'.
	bank send: 'plus 10' to: 'letters' key: 'bo' ].
```

When the block ends, the transaction is committed. When an error or a `return` leaves the
block, it is given up. It is given up too when one of its records is lost, also when the block
catches the error. `inTransaction:` then signals that error at the end.

Only consumers with `readsCommitted: true` leave out what was given up. The others read it.

The `transactionalId:` is a name that stays the same when the program starts again, and that
no other producer has at the same time. When a second one starts with the same name, the first
one is refused from then on.

To read records, write others, and commit both together:

```smalltalk
reader := KafkaConsumer on: 'localhost:9092' group: 'translators' topics: #( 'letters' ).
reader commitsAlone: false; readsCommitted: true.

records := reader poll: 5 seconds.
bank inTransaction: [
	records do: [ :each | bank send: each valueString asUppercase to: 'letters' key: each key ].
	bank commitOffsetsOf: reader ].
```

When the transaction is given up, send `seekToCommitted` to the consumer. It then reads the
same records again.

Transactions need `transaction.version` 2 in the cluster. A cluster that was made with Apache
Kafka 4.0 or later has it. One that was upgraded may need
`kafka-features.sh upgrade --feature transaction.version=2`.

```smalltalk
reader close.
bank close.
producer close.
administration deleteTopic: 'letters'; close.
```
