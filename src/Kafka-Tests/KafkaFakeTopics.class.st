"
I keep batches of records for a KafkaFakeBroker, for the tests of what reads them. I answer as a real broker does: from the batch that has the asked offset, cut at a size, with the ends of transactions and the list of those that were given up.

```
topics := KafkaFakeTopics on: broker topics: #( 'fruits' ) partitions: 1.
topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
```

- batches: from a place to associations of an offset and the bytes;
- starts: the first offset of a place, when old records were deleted;
- open: from a place and a producer id to the first offset of its transaction;
- aborted: from a place to arrays of a producer id, the first offset and the last one;
- refusal: a block that gets the name of a topic and the number of a partition, and answers the code of an error, or nil;
- limit: how many bytes of a partition I send at most, when there is a whole batch in them.
"
Class {
	#name : 'KafkaFakeTopics',
	#superclass : 'Object',
	#instVars : [
		'broker',
		'names',
		'guard',
		'batches',
		'starts',
		'open',
		'aborted',
		'refusal',
		'limit'
	],
	#category : 'Kafka-Tests-Consumer',
	#package : 'Kafka-Tests',
	#tag : 'Consumer'
}

{ #category : 'instance creation' }
KafkaFakeTopics class >> on: aKafkaFakeBroker topics: topicNames partitions: count [

	^ self new
		  setBroker: aKafkaFakeBroker topics: topicNames partitions: count;
		  yourself
]

{ #category : 'answering' }
KafkaFakeTopics >> abortedFrom: offset at: aPlace [

	^ (aborted at: aPlace ifAbsent: [ #(  ) ]) select: [ :each | each third >= offset ] thenCollect: [ :each |
			  KafkaFetchResponseAbortedTransaction new
				  producerId: each first;
				  firstOffset: each second;
				  yourself ]
]

{ #category : 'writing' }
KafkaFakeTopics >> add: strings to: aString at: index [
	"One batch. The time of a record is its offset, in milliseconds."

	self
		add: strings
		to: aString
		at: index
		producer: nil
]

{ #category : 'writing' }
KafkaFakeTopics >> add: strings to: aString at: index producer: producerIdOrNil [
	"With a producer id, in a transaction that #end:commit:to:at: ends."

	guard critical: [
			| writer place start |
			place := aString -> index.
			start := self endOf: place.
			writer := KafkaRecordBatchWriter new.
			strings doWithIndex: [ :each :i |
					writer
						key: nil
						value: each utf8Encoded
						headers: #(  )
						timestamp: start + i - 1 ].
			writer finish.
			producerIdOrNil ifNotNil: [
					writer
						producerId: producerIdOrNil
						epoch: 0
						sequence: 0
						transactional: true.
					open
						at: {
								place.
								producerIdOrNil }
						ifAbsentPut: [ start ] ].
			self keep: writer bytes at: place size: strings size ]
]

{ #category : 'writing' }
KafkaFakeTopics >> addBytes: aByteArray to: aString at: index [
	"A batch of one record that is not right."

	guard critical: [ self keep: aByteArray at: aString -> index size: 1 ]
]

{ #category : 'answering' }
KafkaFakeTopics >> bytesFrom: offset at: aPlace to: end [
	"The last batch can be cut, but never the first one."

	| found first |
	found := (batches at: aPlace ifAbsent: [ #(  ) ]) select: [ :each | each second > offset and: [ each second <= end ] ].
	found ifEmpty: [ ^ #[  ] ].
	first := found first third size.
	^ (ByteArray streamContents: [ :stream | found do: [ :each | stream nextPutAll: each third ] ]) in: [ :all |
		  all first: (all size min: (first max: limit)) ]
]

{ #category : 'settings' }
KafkaFakeTopics >> deleteBefore: offset in: aString at: index [

	guard critical: [ starts at: aString -> index put: offset ]
]

{ #category : 'writing' }
KafkaFakeTopics >> end: producerId commit: isCommit to: aString at: index [
	"The broker writes the end of a transaction as a batch that is not for the user."

	guard critical: [
			| place first |
			place := aString -> index.
			first := open removeKey: {
					         place.
					         producerId }.
			isCommit ifFalse: [
					(aborted at: place ifAbsentPut: [ OrderedCollection new ]) add: {
							producerId.
							first.
							(self endOf: place) } ].
			self keep: (self markerOf: producerId commit: isCommit) at: place size: 1 ]
]

{ #category : 'private' }
KafkaFakeTopics >> endOf: aPlace [

	^ (batches at: aPlace ifAbsent: [ ^ 0 ]) last second
]

{ #category : 'answering' }
KafkaFakeTopics >> fetch: aFetchRequest [
	"A real broker waits when it has nothing new. I wait less."

	| response |
	response := KafkaFetchResponse new.
	response responses: (guard critical: [
				 aFetchRequest topics collect: [ :topic |
						 | name |
						 name := names detect: [ :each | (broker idOf: each) = topic topicId ].
						 KafkaFetchResponseFetchableTopic new
							 topic: name;
							 topicId: topic topicId;
							 partitions:
								 (topic partitions collect: [ :each | self partition: each at: name -> each partition level: aFetchRequest isolationLevel ]);
							 yourself ] ]).
	(response responses allSatisfy: [ :topic | topic partitions allSatisfy: [ :each | each records isEmpty ] ]) ifTrue: [
		(aFetchRequest maxWaitMs min: 20) milliSeconds wait ].
	^ response
]

{ #category : 'initialization' }
KafkaFakeTopics >> initialize [

	super initialize.
	guard := Semaphore forMutualExclusion.
	batches := Dictionary new.
	starts := Dictionary new.
	open := Dictionary new.
	aborted := Dictionary new.
	refusal := [ nil ].
	limit := SmallInteger maxVal
]

{ #category : 'private' }
KafkaFakeTopics >> keep: aByteArray at: aPlace size: count [
	"The broker writes the offset into the batch. The checksum does not cover it."

	| start writer |
	start := self endOf: aPlace.
	writer := KafkaWriter new.
	writer int64: start.
	aByteArray
		replaceFrom: 1
		to: 8
		with: writer bytes
		startingAt: 1.
	(batches at: aPlace ifAbsentPut: [ OrderedCollection new ]) add: {
			start.
			(start + count).
			aByteArray }
]

{ #category : 'settings' }
KafkaFakeTopics >> limit: anInteger [

	limit := anInteger
]

{ #category : 'private' }
KafkaFakeTopics >> markerOf: producerId commit: isCommit [

	| writer |
	writer := KafkaRecordBatchWriter new.
	writer
		key: {
				0.
				0.
				0.
				(isCommit
					 ifTrue: [ 1 ]
					 ifFalse: [ 0 ]) } asByteArray
		value: #[ 0 0 0 0 0 1 ]
		headers: #(  )
		timestamp: 0;
		finish;
		producerId: producerId
		epoch: 0
		sequence: -1
		transactional: true.
	writer bytes at: 23 put: 48.
	writer writeChecksum.
	^ writer bytes
]

{ #category : 'answering' }
KafkaFakeTopics >> offsetAt: timestamp in: aPlace level: isolationLevel [

	timestamp = -2 ifTrue: [ ^ self startOf: aPlace ].
	timestamp = -1 ifTrue: [
			^ isolationLevel = 1
				  ifTrue: [ self stableEndOf: aPlace ]
				  ifFalse: [ self endOf: aPlace ] ].
	^ timestamp < (self endOf: aPlace)
		  ifTrue: [ timestamp max: (self startOf: aPlace) ]
		  ifFalse: [ -1 ]
]

{ #category : 'answering' }
KafkaFakeTopics >> offsets: aListOffsetsRequest [

	| response |
	response := KafkaListOffsetsResponse new.
	response topics: (guard critical: [
				 aListOffsetsRequest topics collect: [ :topic |
						 KafkaListOffsetsResponseTopic new
							 name: topic name;
							 partitions: (topic partitions collect: [ :each |
											  KafkaListOffsetsResponsePartition new
												  partitionIndex: each partitionIndex;
												  offset:
													  (self offsetAt: each timestamp in: topic name -> each partitionIndex level: aListOffsetsRequest isolationLevel);
												  yourself ]);
							 yourself ] ]).
	^ response
]

{ #category : 'answering' }
KafkaFakeTopics >> partition: aFetchPartition at: aPlace level: isolationLevel [

	| data offset code |
	offset := aFetchPartition fetchOffset.
	code := (refusal cull: aPlace key cull: aPlace value) ifNil: [
			        (offset between: (self startOf: aPlace) and: (self endOf: aPlace))
				        ifTrue: [ 0 ]
				        ifFalse: [ 1 ] ].
	data := KafkaFetchResponsePartitionData new.
	data
		partitionIndex: aPlace value;
		errorCode: code;
		highWatermark: (self endOf: aPlace);
		lastStableOffset: (self stableEndOf: aPlace);
		logStartOffset: (self startOf: aPlace);
		records: (code = 0
				 ifTrue: [
						 self bytesFrom: offset at: aPlace to: (isolationLevel = 1
									  ifTrue: [ self stableEndOf: aPlace ]
									  ifFalse: [ self endOf: aPlace ]) ]
				 ifFalse: [ #[  ] ]);
		abortedTransactions: (isolationLevel = 1 ifTrue: [ self abortedFrom: offset at: aPlace ]).
	^ data
]

{ #category : 'settings' }
KafkaFakeTopics >> refuse: aBlock [

	refusal := aBlock
]

{ #category : 'initialization' }
KafkaFakeTopics >> setBroker: aKafkaFakeBroker topics: topicNames partitions: count [

	broker := aKafkaFakeBroker.
	names := topicNames.
	broker
		leadTopics: topicNames partitions: count;
		on: KafkaFetchRequest
		do: [ :request | self fetch: request ];
		on: KafkaListOffsetsRequest
		do: [ :request | self offsets: request ]
]

{ #category : 'private' }
KafkaFakeTopics >> stableEndOf: aPlace [
	"Before the first transaction that is still open."

	^ open associations inject: (self endOf: aPlace) into: [ :end :each |
			  each key first = aPlace
				  ifTrue: [ end min: each value ]
				  ifFalse: [ end ] ]
]

{ #category : 'private' }
KafkaFakeTopics >> startOf: aPlace [

	^ starts at: aPlace ifAbsent: [ 0 ]
]
