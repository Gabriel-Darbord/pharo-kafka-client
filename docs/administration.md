# Administration

```smalltalk
administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'parcels' partitions: 3.
administration topicNamed: 'parcels'. "=> topic 'parcels' with 3 partitions"
```

An administration keeps nothing. Each message asks the cluster.

## Topics

| Message | Meaning |
| --- | --- |
| `topics` | all topics, without those that Kafka has for itself |
| `allTopics` | these too |
| `topicNamed:` | one topic, or an error |
| `createTopic:` | with as many partitions as the broker is set to give |
| `createTopic:partitions:` | with so many |
| `createTopic:partitions:replicas:settings:` | also with the number of copies, and a dictionary of settings, as `cleanup.policy` |
| `deleteTopic:` | the topic and its records are gone |
| `lastRecords: 10 of:` | the last records, sorted by their time |

A topic that was created can be used at once: the answer comes when all its partitions have a
leader.

## Groups, and how far they are behind

```smalltalk
producer := KafkaProducer on: 'localhost:9092'.
1 to: 5 do: [ :each | producer send: 'parcel' to: 'parcels' key: 'same' ].
producer flush.
consumer := KafkaConsumer on: 'localhost:9092' group: 'drivers' topics: #( 'parcels' ).
2 timesRepeat: [ consumer next ].
consumer commit.

group := administration groupNamed: 'drivers'.
group delay. "=> 3"
group members size. "=> 1"
```

- `delay` counts the records that nobody in the group has read yet. Kafka calls it *lag*.
- `places` has one entry for each partition: the `offset` of the group, the `end` of the
  partition, the `delay`, and the `member` that reads it.
- `members` has the consumers, each with its `clientId`, its `host` and its `partitions`. A
  [member that lasts](consumer.md#members-that-last) also has an `instanceId`.
- `state` is `'Stable'`, `'Empty'`, and so on. `type` is `'consumer'` or `'classic'`.

What a broker has counted as an offset can also be the mark of a transaction. So after
transactions, `delay` can be larger than the number of records.

`administration groups` has all of them. `deleteGroup:` forgets the places of a group that has
no members.

## Errors

What a cluster refuses is a `KafkaServerError`, with the name that Apache Kafka gives it:

```smalltalk
[ administration createTopic: 'parcels' ]
	on: KafkaServerError
	do: [ :error | error name ]. "=> 'TOPIC_ALREADY_EXISTS'"
```

```smalltalk
consumer close.
producer close.
administration deleteGroup: 'drivers'; deleteTopic: 'parcels'; close.
```
