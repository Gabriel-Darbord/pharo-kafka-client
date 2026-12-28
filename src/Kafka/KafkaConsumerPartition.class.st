"
I am a partition that a consumer reads, and the place where it is.

```
consumer partitions collect: [ :each | each -> each lag ]
```

- position: the offset of the next record for the user, nil when it has to be looked up. This is what is committed;
- fetchOffset: the offset of the next record to ask the broker for. It is ahead of position, because records are asked for before they are needed;
- version: changes each time that the place is set. What was asked for before that is of no use then;
- chunkCount: how many KafkaFetchedRecords of mine wait for the user;
- isOutOfRange: whether the broker has no record at my place any more, so the committed place is of no use;
- failures: how many attempts in a row have failed;
- highWatermark: the offset after the last record that can be read;
- leaderEpoch: which leader wrote the last record before my position, -1 when nobody knows;
- checkedEpoch: the leader that has the records up to my position, as far as I know. It is nil when nobody has asked. Only this leader is asked for records;
- topicId: of the topic when a leader was last checked, nil before that. A topic that is made again counts its leaders from 0;
- servedAt: when the broker last sent me something. Those who wait the longest are asked for first.
"
Class {
	#name : 'KafkaConsumerPartition',
	#superclass : 'KafkaPartitionState',
	#instVars : [
		'position',
		'fetchOffset',
		'version',
		'chunkCount',
		'isFetching',
		'isOutOfRange',
		'failures',
		'highWatermark',
		'leaderEpoch',
		'servedAt',
		'checkedEpoch',
		'topicId'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'fetching' }
KafkaConsumerPartition >> addChunkUpTo: anInteger [

	fetchOffset := anInteger.
	chunkCount := chunkCount + 1.
	servedAt := Time millisecondClockValue
]

{ #category : 'moving' }
KafkaConsumerPartition >> advanceTo: anInteger leaderEpoch: anotherInteger [
	"The user has read all before this offset."

	position := anInteger.
	leaderEpoch := anotherInteger
]

{ #category : 'fetching' }
KafkaConsumerPartition >> beginFetch [

	isFetching := true
]

{ #category : 'accessing' }
KafkaConsumerPartition >> checkedEpoch [

	^ checkedEpoch
]

{ #category : 'fetching' }
KafkaConsumerPartition >> endFetch [

	isFetching := false.
	failures := 0
]

{ #category : 'fetching' }
KafkaConsumerPartition >> failFetch [

	isFetching := false.
	failures := failures + 1
]

{ #category : 'accessing' }
KafkaConsumerPartition >> failures [

	^ failures
]

{ #category : 'accessing' }
KafkaConsumerPartition >> fetchOffset [

	^ fetchOffset
]

{ #category : 'testing' }
KafkaConsumerPartition >> hasChunks [

	^ chunkCount > 0
]

{ #category : 'testing' }
KafkaConsumerPartition >> hasPosition [

	^ position isNotNil
]

{ #category : 'accessing' }
KafkaConsumerPartition >> highWatermark [
	"nil before the first answer."

	^ highWatermark
]

{ #category : 'accessing' }
KafkaConsumerPartition >> highWatermark: anInteger [

	highWatermark := anInteger
]

{ #category : 'initialization' }
KafkaConsumerPartition >> initialize [

	super initialize.
	version := 0.
	chunkCount := 0.
	isFetching := false.
	isOutOfRange := false.
	failures := 0.
	servedAt := 0.
	leaderEpoch := -1
]

{ #category : 'testing' }
KafkaConsumerPartition >> isFetchableAt: milliseconds [

	^ self wantsRecords and: [ retryTime <= milliseconds ]
]

{ #category : 'testing' }
KafkaConsumerPartition >> isNewerThan: aKafkaMetadata [
	"Whether the metadata do not know yet the leader that wrote the last record before my position. They come from a broker that is behind."

	| epoch |
	epoch := aKafkaMetadata leaderEpochOf: partition in: topic.
	^ epoch isNotNil and: [ leaderEpoch > epoch and: [ topicId isNil or: [ topicId = (aKafkaMetadata topicNamed: topic) id ] ] ]
]

{ #category : 'testing' }
KafkaConsumerPartition >> isOutOfRange [

	^ isOutOfRange
]

{ #category : 'accessing' }
KafkaConsumerPartition >> key [
	"How a consumer and its group name me."

	^ topic -> partition
]

{ #category : 'testing' }
KafkaConsumerPartition >> knowsLeaderEpoch [
	"Whether my place can be compared with the log of a new leader."

	^ leaderEpoch >= 0
]

{ #category : 'accessing' }
KafkaConsumerPartition >> lag [
	"How many records are left to read, nil when it is not known yet."

	^ (position isNil or: [ highWatermark isNil ]) ifFalse: [ highWatermark - position max: 0 ]
]

{ #category : 'accessing' }
KafkaConsumerPartition >> leaderEpoch [

	^ leaderEpoch
]

{ #category : 'moving' }
KafkaConsumerPartition >> leaveRange [

	self moveTo: nil leaderEpoch: -1.
	isOutOfRange := true
]

{ #category : 'moving' }
KafkaConsumerPartition >> moveTo: anIntegerOrNil leaderEpoch: anotherInteger [
	"What was asked for until now is of no use any more."

	version := version + 1.
	position := anIntegerOrNil.
	fetchOffset := anIntegerOrNil.
	leaderEpoch := anotherInteger.
	checkedEpoch := nil.
	chunkCount := 0.
	isFetching := false.
	isOutOfRange := false.
	retryTime := 0
]

{ #category : 'fetching' }
KafkaConsumerPartition >> nextFetchTime [
	"In milliseconds, nil when I have enough or do not know my place."

	^ self wantsRecords ifTrue: [ retryTime ]
]

{ #category : 'moving' }
KafkaConsumerPartition >> noteCheckedIn: aKafkaMetadata [

	checkedEpoch := aKafkaMetadata leaderEpochOf: partition in: topic.
	topicId := (aKafkaMetadata topicNamed: topic) id
]

{ #category : 'accessing' }
KafkaConsumerPartition >> position [

	^ position
]

{ #category : 'printing' }
KafkaConsumerPartition >> printOn: aStream [

	super printOn: aStream.
	position ifNotNil: [
			aStream
				nextPutAll: ' at ';
				print: position ]
]

{ #category : 'fetching' }
KafkaConsumerPartition >> removeChunk [

	chunkCount := chunkCount - 1
]

{ #category : 'accessing' }
KafkaConsumerPartition >> servedAt [

	^ servedAt
]

{ #category : 'accessing' }
KafkaConsumerPartition >> version [

	^ version
]

{ #category : 'testing' }
KafkaConsumerPartition >> wantsRecords [

	^ fetchOffset isNotNil and: [ isFetching not and: [ chunkCount < 2 ] ]
]
