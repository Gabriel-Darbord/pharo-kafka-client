"
I hold the batches of a producer for one partition, and decide which one may go next. My order is the order of the records in the partition.

A batch is first in waiting, where the last one still takes records. Then it is in inFlight until the broker answers. When it has to be sent again, it is in retrying, sorted by its sequence.

An idempotent producer numbers its records, and the broker takes a batch only when it follows the one before. So when one batch fails, those that were sent behind it are refused too. I send them again one after the other, the lowest first, and nothing new before they are done.

When the broker refuses the lowest one because of its number, there is a gap: a batch before it was lost for good. The broker has then taken none of those that come after the gap. I start again at 0, under a new epoch of the producer, once nothing is on its way.

A broker takes any number from a producer that it does not know yet. So a second batch could overtake the first one when that one has to be sent again. Until the broker has confirmed one batch, only one is on its way.

- isRecognized: whether it has confirmed one;
- retryTime: when I may send again after a failure, in milliseconds;
- refusedMetadata: the metadata that named the wrong leader. I wait for other metadata.
"
Class {
	#name : 'KafkaPartitionQueue',
	#superclass : 'Object',
	#instVars : [
		'topic',
		'partition',
		'waiting',
		'retrying',
		'inFlight',
		'nextSequence',
		'producerId',
		'epoch',
		'needsNewEpoch',
		'retryTime',
		'refusedMetadata',
		'isRecognized'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'instance creation' }
KafkaPartitionQueue class >> topic: aString partition: index [

	^ self new
		  setTopic: aString partition: index;
		  yourself
]

{ #category : 'adding' }
KafkaPartitionQueue >> add: aKafkaProducerBatch [

	waiting addLast: aKafkaProducerBatch
]

{ #category : 'answers' }
KafkaPartitionQueue >> batchesOlderThan: milliseconds [
	"Those that wait to be sent since before this time."

	^ retrying , waiting select: [ :each | each startTime < milliseconds ]
]

{ #category : 'numbering' }
KafkaPartitionQueue >> beRecognized [
	"The broker has confirmed a batch."

	isRecognized := true
]

{ #category : 'answers' }
KafkaPartitionQueue >> beginAgainWithNewEpoch [
	"There is a gap in the numbers. As soon as nothing is on its way, somebody has to call #startWithProducerId:epoch:transactional:."

	needsNewEpoch := true
]

{ #category : 'numbering' }
KafkaPartitionQueue >> forgetNumbers [
	"Another transaction begins."

	nextSequence := nil.
	needsNewEpoch := false
]

{ #category : 'testing' }
KafkaPartitionQueue >> hasWork [
	"Whether there is something to send, now or later."

	^ retrying isNotEmpty or: [ waiting isNotEmpty ]
]

{ #category : 'initialization' }
KafkaPartitionQueue >> initialize [

	super initialize.
	waiting := OrderedCollection new.
	retrying := OrderedCollection new.
	inFlight := OrderedCollection new.
	needsNewEpoch := false.
	isRecognized := false.
	retryTime := 0
]

{ #category : 'private' }
KafkaPartitionQueue >> isFullWith: count [

	^ inFlight size >= (isRecognized
		   ifTrue: [ count ]
		   ifFalse: [ 1 ])
]

{ #category : 'answers' }
KafkaPartitionQueue >> isLowest: aKafkaProducerBatch [
	"Whether no other batch before it is without an answer."

	^ inFlight , retrying allSatisfy: [ :each | each == aKafkaProducerBatch or: [ aKafkaProducerBatch precedes: each ] ]
]

{ #category : 'testing' }
KafkaPartitionQueue >> isNumbered [

	^ nextSequence isNotNil
]

{ #category : 'testing' }
KafkaPartitionQueue >> isOnItsWay: aKafkaProducerBatch [

	^ inFlight includes: aKafkaProducerBatch
]

{ #category : 'testing' }
KafkaPartitionQueue >> needsNewEpoch [
	"Whether the numbers have to begin again, and can: nothing is on its way."

	^ needsNewEpoch and: [ inFlight isEmpty ]
]

{ #category : 'sending' }
KafkaPartitionQueue >> nextTimeWithLinger: milliseconds limit: count [
	"When something can be ready without any other event, or nil."

	(needsNewEpoch or: [ self hasWork not ]) ifTrue: [ ^ nil ].
	retrying ifNotEmpty: [ ^ retryTime ].
	(self isFullWith: count) ifTrue: [ ^ nil ].
	^ retryTime max: waiting first startTime + milliseconds
]

{ #category : 'accessing' }
KafkaPartitionQueue >> notOnTheirWay [

	^ retrying , waiting
]

{ #category : 'numbering' }
KafkaPartitionQueue >> number: aKafkaProducerBatch transactional: aBoolean [

	aKafkaProducerBatch
		producerId: producerId
		epoch: epoch
		sequence: nextSequence
		transactional: aBoolean.
	nextSequence := nextSequence + aKafkaProducerBatch count bitAnd: 16r7FFFFFFF
]

{ #category : 'adding' }
KafkaPartitionQueue >> openBatchFor: recordSize limit: batchSize [
	"The batch that still has room for so many bytes, or nil."

	| last |
	waiting ifEmpty: [ ^ nil ].
	last := waiting last.
	^ last size + recordSize <= batchSize ifTrue: [ last ]
]

{ #category : 'accessing' }
KafkaPartitionQueue >> partition [

	^ partition
]

{ #category : 'printing' }
KafkaPartitionQueue >> printOn: aStream [

	super printOn: aStream.
	aStream
		nextPutAll: ' for ';
		nextPutAll: topic;
		nextPut: $-;
		print: partition;
		nextPutAll: ', waiting: ';
		print: waiting size;
		nextPutAll: ', on their way: ';
		print: inFlight size;
		nextPutAll: ', to be sent again: ';
		print: retrying size
]

{ #category : 'sending' }
KafkaPartitionQueue >> readyBatchAt: now linger: milliseconds limit: count [
	"The batch that may be sent now, or nil. At most so many are on their way."

	| first |
	(needsNewEpoch or: [ now < retryTime ]) ifTrue: [ ^ nil ].
	retrying ifNotEmpty: [
			first := retrying first.
			^ (inFlight allSatisfy: [ :each | first precedes: each ]) ifTrue: [ first ] ].
	(waiting isEmpty or: [ self isFullWith: count ]) ifTrue: [ ^ nil ].
	first := waiting first.
	^ (waiting size > 1 or: [ now - first startTime >= milliseconds ]) ifTrue: [ first ]
]

{ #category : 'accessing' }
KafkaPartitionQueue >> refusedMetadata [

	^ refusedMetadata
]

{ #category : 'accessing' }
KafkaPartitionQueue >> refusedMetadata: aKafkaMetadata [

	refusedMetadata := aKafkaMetadata
]

{ #category : 'answers' }
KafkaPartitionQueue >> remove: aKafkaProducerBatch [
	"The broker has it, or it is lost for good."

	inFlight
		remove: aKafkaProducerBatch
		ifAbsent: [ retrying remove: aKafkaProducerBatch ifAbsent: [ waiting remove: aKafkaProducerBatch ifAbsent: [ ] ] ]
]

{ #category : 'answers' }
KafkaPartitionQueue >> retry: aKafkaProducerBatch at: milliseconds [
	"It goes before the first one that has a higher number."

	| index |
	inFlight remove: aKafkaProducerBatch.
	index := retrying findFirst: [ :each | aKafkaProducerBatch precedes: each ].
	index = 0
		ifTrue: [ retrying addLast: aKafkaProducerBatch ]
		ifFalse: [ retrying add: aKafkaProducerBatch beforeIndex: index ].
	self retryAt: milliseconds
]

{ #category : 'answers' }
KafkaPartitionQueue >> retryAt: milliseconds [

	retryTime := retryTime max: milliseconds
]

{ #category : 'initialization' }
KafkaPartitionQueue >> setTopic: aString partition: index [

	topic := aString.
	partition := index
]

{ #category : 'numbering' }
KafkaPartitionQueue >> startWithProducerId: anInteger epoch: anotherInteger transactional: aBoolean [
	"The numbers begin at 0. The batches that were refused get new ones."

	producerId = anInteger ifFalse: [ isRecognized := false ].
	producerId := anInteger.
	epoch := anotherInteger.
	nextSequence := 0.
	needsNewEpoch := false.
	retrying do: [ :each | self number: each transactional: aBoolean ]
]

{ #category : 'sending' }
KafkaPartitionQueue >> take: aKafkaProducerBatch transactional: aBoolean [
	"It goes on its way. It gets its number the first time, and keeps it."

	retrying remove: aKafkaProducerBatch ifAbsent: [ waiting remove: aKafkaProducerBatch ].
	inFlight addLast: aKafkaProducerBatch.
	aKafkaProducerBatch prepare.
	(self isNumbered and: [ aKafkaProducerBatch sequence isNil ]) ifTrue: [ self number: aKafkaProducerBatch transactional: aBoolean ]
]

{ #category : 'accessing' }
KafkaPartitionQueue >> topic [

	^ topic
]

{ #category : 'accessing' }
KafkaPartitionQueue >> unfinished [
	"All my batches, wherever they are."

	^ inFlight , retrying , waiting
]
