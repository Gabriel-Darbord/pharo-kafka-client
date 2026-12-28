# Read records

```smalltalk
administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'news' partitions: 2.
producer := KafkaProducer on: 'localhost:9092'.
1 to: 10 do: [ :each | producer send: each printString to: 'news' key: 'same' ].
producer flush.
```

## Alone

Without a group, a consumer reads all partitions of its topics, and nobody keeps its place:

```smalltalk
consumer := KafkaConsumer on: 'localhost:9092' topics: #( 'news' ).
consumer upToEnd size. "=> 10"
```

It can go to any place, before the first record or later:

| Message | The next record is |
| --- | --- |
| `seekToBeginning`, `seekToEnd` | the first one, or the next one that is written |
| `seekToLast: 5` | the fifth from the end of each partition |
| `seekToTime: aDateAndTime` | the first one of this time or later |
| `seek: offset partition: 0 of: 'news'` | the one with this offset |

```smalltalk
consumer seekToBeginning.
consumer next offset. "=> 0"
consumer close.
```

`onlyPartitions: #( 1 )` leaves the other partitions out.

[In the image](in-pharo.md) shows the ways to get at the records: `do:`, `next`, `poll:`,
`upToEnd`.

## In a group

The consumers of one group share the partitions, and the cluster keeps the place of the group.
When one comes, leaves or dies, the others take over or give away partitions:

```smalltalk
consumer := KafkaConsumer on: 'localhost:9092' group: 'press' topics: #( 'news' ).
(1 to: 4) collect: [ :each | consumer next valueString ]. "=> #('1' '2' '3' '4')"
consumer close.

consumer := KafkaConsumer on: 'localhost:9092' group: 'press' topics: #( 'news' ).
consumer next valueString. "=> '5'"
```

A partition has one reader in a group. So more consumers than partitions leave some without
work.

A group that is new begins at the first record. This is not what the Java client does: it
begins at the end, and so it can miss records without a word. `startsAt: #latest` does the
same, and `startsAt: #error` signals `KafkaNoPlace`. The setting also says what happens when
the records at the place of the group were deleted since, and [when a log is
cut](#when-a-log-is-cut).

## Topics by pattern

Instead of names, a group can have a pattern. The consumers read all topics whose name fits it,
also those that are created later:

```smalltalk
administration createTopic: 'news-sport'; createTopic: 'news-music'.
producer send: 'goal' to: 'news-sport'; send: 'song' to: 'news-music'; flush.
reader := KafkaConsumer on: 'localhost:9092' group: 'archive' topicsMatching: 'news-.*'.
({ reader next. reader next } collect: [ :each | each valueString ]) sorted. "=> #('goal' 'song')"
reader close.
```

- The broker compares the pattern, not the client. It is written in the syntax of
  [RE2](https://github.com/google/re2/wiki/Syntax), and the whole name must fit. A pattern that
  the broker cannot read is a `KafkaServerError` with the name `'INVALID_REGULAR_EXPRESSION'`.
- The broker looks for new topics from time to time, so a topic that is created can wait some
  seconds or minutes for its first reader. A new topic begins as `startsAt:` says it.
- The topics in which Apache Kafka keeps its own data, such as `__consumer_offsets`, are left
  out, also with the pattern `'.*'`. To read one, give its name with `topics:`. The broker does
  not leave them out: it still shares their partitions among the members, and so one member can
  get more of the other partitions than the next one. A pattern that does not fit these names
  prevents this, for example `'[^_].*'`.
- A topic can be deleted while it is read. The consumer goes on with the others. It does not
  wait to commit its place in the topic that is gone.
- Only a group can have a pattern. Alone, choose the names with the administration:
  `administration topics select: [ :each | each name beginsWith: 'news-' ]`.

## Members that last

When a consumer leaves, the others share its partitions, and they share again when it is back.
For a program that only restarts this is not needed. Give the consumer a name that stays the
same, and its partitions wait for it. The Java client calls the name `group.instance.id`:

```smalltalk
consumer close.
consumer := KafkaConsumer on: 'localhost:9092' group: 'press' topics: #( 'news' ).
consumer groupInstanceId: 'desk-1'.
consumer next valueString. "=> '6'"
consumer close.
(administration groupNamed: 'press') members size. "=> 1"

consumer := KafkaConsumer on: 'localhost:9092' group: 'press' topics: #( 'news' ).
consumer groupInstanceId: 'desk-1'.
consumer next valueString. "=> '7'"
```

- Say the name before the first record. Each consumer of the group needs a name of its own.
- After `close`, nobody reads the partitions of this consumer until it is back, or until the
  session timeout of the group is over. This is 45 seconds, and a setting of the group on the
  broker: `consumer.session.timeout.ms`.
- `closeForGood` gives the partitions to the others at once.
- After a crash, the broker does not know yet that the consumer is gone, and refuses another
  one with its name. The new consumer tries again until `retryTimeout:` is over. The Java client
  gives up at once.

## What counts as read

- With `do:`, a record counts as read **when the block has ended** with it. An error in the
  block leaves `do:`, and the record comes again.
- With `next` and `poll:`, records count as read when you have them.

What counts as read is *committed*: every five seconds (`commitInterval:`), when a partition
goes to another consumer, and by `close`. `commit` does it at once. With
`commitsAlone: false`, only `commit` does it.

## Which records can come twice

Each record is read **at least once**. In a group, a record comes twice only in these cases:

- **A consumer dies.** The virtual machine is killed, or the network is gone. What it read
  after its last commit is read again by another one: the last records of each of its
  partitions, those of at most `commitInterval` and the time that the commit takes.
- **A consumer is put out of the group.** This happens when the broker hears nothing from it
  for 45 seconds, or when the block of `do:`, or your code between two calls of `next`, takes
  longer than `pollInterval:`, which is 5 minutes. It then loses its partitions, and joins
  again with the next call.
- **The commit fails** when a partition is given away, because the coordinator of the group
  cannot be reached.
- **You go back** with a `seek`, or an error leaves the block of `do:`.

A consumer that is closed, and Pharo when it quits, commit first. Then nothing comes twice.

To have each record count once, make the work repeatable, or write the results to Kafka in a
[transaction](producer.md#transactions) together with the places.

A record is never left out, with one exception: `next` and `poll:` count a record as read when
you have it. If your code fails later, it does not come again. `do:` does not have this gap,
and neither has `commitsAlone: false`.

## When partitions come and go

`whenAssigned:` and `whenRevoked:` take a block each. It gets the partitions, as
`KafkaConsumerPartition` objects, which know their `topic` and their number, `partition`. The
second one runs before the partitions are given away, so there is time to write down what
belongs to them.

```smalltalk
numbers := Set new.
watcher := KafkaConsumer on: 'localhost:9092' group: 'watchers' topics: #( 'news' ).
watcher whenAssigned: [ :partitions | partitions do: [ :each | numbers add: each partition ] ].
watcher whenRevoked: [ :partitions | partitions do: [ :each | numbers remove: each partition ] ].
watcher next.
numbers sorted "=> #(0 1)"
watcher close.
```

## Which protocol of groups

Apache Kafka has two protocols for groups. In the *classic* one, a consumer is chosen to share
out the partitions, and all of them stop while it does that. In the new one
([KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)), the broker shares them out, and only
the partitions that move stop.

**This client speaks the new one only.** The Java client 4.4.0 still takes the classic one
when nobody says `group.protocol=consumer`. The new one is complete since Apache Kafka 4.0,
needs much less code in a client, and every broker that this client supports has it.

Both kinds of consumers can be in the same group. The broker moves the group to the new
protocol when the first new consumer joins, and back when the last one leaves. So you can add
Pharo to a group of older Java programs. Their assignor must be one of those that come with
Apache Kafka.

## Settings

Set these before the first record:

| Message | Default | Meaning |
| --- | --- | --- |
| `startsAt:` | `#earliest` | where a partition begins without a place |
| `readsCommitted:` | `false` | leave out open transactions and those that were given up |
| `maximumWait:` | 500 milliseconds | how long the broker waits when it has nothing new |
| `minimumBytes:` | 1 | how much the broker gathers before it answers |
| `maximumBytes:` | 50 MB | the largest answer |
| `maximumPartitionBytes:` | 1 MB | the most of one partition in an answer |
| `maximumUnpackedSize:` | 100 MB | a batch that is larger once unpacked is refused |

`keyDecoder:` and `valueDecoder:` take a block that makes an object of the bytes.

## When a log is cut

A cluster can elect a leader that is behind (`unclean.leader.election.enable`). Then the last
records are gone, also those that the consumer has read, and other records take their offsets.
The consumer notices this as the Java client does: before it asks a new leader for records, it
compares the log of this leader with its own place. What happens then is said by `startsAt:`:

| `startsAt:` | The consumer |
| --- | --- |
| `#earliest`, `#latest` | goes on at the offset where the log was cut. So it reads the records that are new there |
| `#error` | signals `KafkaTruncatedLog`. Its `offsets` say for each partition where the log was cut |

After the error the consumer stays at its place, and the error comes again until a `seek` says
where to go on:

```smalltalk
strict := KafkaConsumer on: 'localhost:9092' topics: #( 'news' ).
strict startsAt: #error; seekToBeginning.
[ strict next ]
	on: KafkaTruncatedLog
	do: [ :error |
		error offsets keysAndValuesDo: [ :place :offset |
			strict seek: offset partition: place value of: place key ] ].
strict close.
```

In rare cases the new leader does not know where the log was cut. Then `#earliest` and
`#latest` begin as without a place, and the offset in the error is `nil`.

A group keeps with its place what is needed to compare it. So the consumer also notices it when
nobody read while the log was cut. After a `seek` to an offset there is nothing to compare until
the next record is read.

A broker can be behind the others for a moment, and not know yet the leader that the group has
read from. Then no log was cut. The consumer waits until the broker knows this leader, and goes
on at its place.

```smalltalk
consumer closeForGood.
producer close.
administration deleteTopic: 'news'; deleteTopic: 'news-sport'; deleteTopic: 'news-music'; close.
```
