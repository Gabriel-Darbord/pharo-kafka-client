# In the image

## Look at a topic

Inspect a topic to see its last records:

```smalltalk
administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'seen' partitions: 2.
topic := administration topicNamed: 'seen'.
topic inspect.
```

![The inspector on a topic, with the time, the place, the key and the value of its last records](images/topic.png)

The place is the partition and the offset in it. A key or a value that is no text is shown as
bytes. These objects have tabs of their own:

| Object | Tabs |
| --- | --- |
| `KafkaAdministration` | the topics, and the groups |
| `KafkaTopic` | the last records, and the partitions with their brokers |
| `KafkaGroup` | where the group is in each partition and how much it has to read, and its members |
| `KafkaRecord` | the value, and the headers |

The tabs read with a consumer that has no group. So they move nobody's place.

The package is `Kafka-Inspector`, and the default group of the baseline loads it.
The group `Core` leaves it out.

## Blocks, streams and collections

A consumer reads in the way that fits:

```smalltalk
producer := KafkaProducer on: 'localhost:9092'.
1 to: 5 do: [ :each | producer send: each printString to: 'seen' key: 'same' ].
producer flush.

consumer := KafkaConsumer on: 'localhost:9092' topics: #( 'seen' ).
consumer next valueString. "=> '1'"
(consumer poll: 1 second) size. "=> 4"
consumer nextWithin: 10 milliSeconds. "=> nil"

consumer seekToBeginning.
consumer upToEnd collect: [ :each | each valueString asInteger ].

total := 0.
consumer seekToBeginning.
consumer upToEndDo: [ :each | total := total + each valueString asInteger ].
total. "=> 15"
```

- `do:` runs a block for each record, now and later, until another process sends `stop` or
  `close`.
- `next` waits for one record. `nextWithin:` waits for some time and then answers `nil`.
- `poll:` answers the records that are there, or waits for some.
- `upToEnd` and `upToEndDo:` stop at the end that the partitions have when they start.

A consumer is for one process at a time. A producer can be used by many.

## Save the image, and quit

Nothing has to be done by hand:

- **Pharo quits.** Producers send what they still have, consumers commit and leave their
  group, and all of them are closed. Together they have 10 seconds. What takes longer is
  left as it is, and a line in the Transcript says so.
- **The image is saved and goes on.** The clients go on too.
- **The saved image is started again.** The clients that it holds were copied while they
  worked. They are closed there, and send nothing. Else a record that waited in a producer
  could be written by the image that was saved, and again by the one that is started. To use
  such a client signals `KafkaClosed`. Make a new one.

A `KafkaAdministration` holds nothing that can be lost. It connects again when it is used.

When the virtual machine is killed, nobody sends or commits anything. The records without a
confirmation may be lost, and the group reads again what it read since the last commit. The
broker notices after 45 seconds that the consumer is gone.

```smalltalk
consumer close.
producer close.
administration deleteTopic: 'seen'; close.
```
