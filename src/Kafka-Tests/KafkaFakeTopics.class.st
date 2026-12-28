"
I keep batches of records for a KafkaFakeBroker, for the tests of what reads them. I answer as a real broker does: from the batch that has the asked offset, cut at a size, with the ends of transactions and the list of those that were given up.

```
topics := KafkaFakeTopics on: broker topics: #( 'fruits' ) partitions: 1.
topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
topics cut: 'fruits' at: 0 to: 1
```

- batches: from a place to arrays of the first offset, the one after the last, the bytes and the epoch of the leader;
- starts: the first offset of a place, when old records were deleted;
- epochs: from a place to the epoch of its leader, when it had more than one;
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
		'limit',
		'epochs'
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
KafkaFakeTopics >> createAgain: aTopicName [
	"With the same name, another id, no records, and a first leader."

	self delete: aTopicName.
	broker renewIdOf: aTopicName.
	guard critical: [ names := names copyWith: aTopicName ]
]

{ #category : 'leaders' }
KafkaFakeTopics >> cut: aString at: index to: offset [
	"As when a broker that was behind becomes the leader. I cut between batches only."

	guard critical: [
			| place |
			place := aString -> index.
			batches at: place put: ((batches at: place) select: [ :each | each second <= offset ]) asOrderedCollection ].
	self elect: aString at: index
]

{ #category : 'settings' }
KafkaFakeTopics >> delete: aTopicName [

	guard critical: [
			names := names copyWithout: aTopicName.
			{
				batches.
				starts.
				epochs } do: [ :each | (each keys select: [ :place | place key = aTopicName ]) do: [ :place | each removeKey: place ] ] ]
]

{ #category : 'settings' }
KafkaFakeTopics >> deleteBefore: offset in: aString at: index [

	guard critical: [ starts at: aString -> index put: offset ]
]

{ #category : 'leaders' }
KafkaFakeTopics >> elect: aString at: index [
	"Another leader, that has all the records."

	guard critical: [
			| place |
			place := aString -> index.
			epochs at: place put: (self epochOf: place) + 1 ]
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

	^ (batches at: aPlace ifAbsent: [ #(  ) ]) ifEmpty: [ 0 ] ifNotEmpty: [ :some | some last second ]
]

{ #category : 'leaders' }
KafkaFakeTopics >> endOf: epoch at: aPlace [
	"The last epoch of my batches that is not newer, and where the next one begins."

	| answer known |
	answer := KafkaOffsetForLeaderEpochResponseEpochEndOffset new.
	answer partition: aPlace value.
	epoch > (self epochOf: aPlace) ifTrue: [ ^ answer ].
	known := batches at: aPlace ifAbsent: [ #(  ) ].
	^ answer
		  leaderEpoch: ((known select: [ :each | each fourth <= epoch ]) inject: epoch into: [ :last :each | each fourth ]);
		  endOffset: (known detect: [ :each | each fourth > epoch ] ifFound: [ :each | each first ] ifNone: [ self endOf: aPlace ]);
		  yourself
]

{ #category : 'leaders' }
KafkaFakeTopics >> endsOf: anOffsetForLeaderEpochRequest [

	| response |
	response := KafkaOffsetForLeaderEpochResponse new.
	response topics: (guard critical: [
				 anOffsetForLeaderEpochRequest topics collect: [ :topic |
						 KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult new
							 topic: topic topic;
							 partitions: (topic partitions collect: [ :each | self endOf: each leaderEpoch at: topic topic -> each partition ]);
							 yourself ] ]).
	^ response
]

{ #category : 'leaders' }
KafkaFakeTopics >> epochOf: aPlace [

	^ epochs at: aPlace ifAbsent: [ 0 ]
]

{ #category : 'leaders' }
KafkaFakeTopics >> fallBehind: aString at: index [
	"As a broker that does not know the last election yet. After the next #elect:at: it does."

	guard critical: [
			| place |
			place := aString -> index.
			epochs at: place put: (self epochOf: place) - 1 ]
]

{ #category : 'answering' }
KafkaFakeTopics >> fetch: aFetchRequest [
	"A real broker waits when it has nothing new. I wait less."

	| response |
	response := KafkaFetchResponse new.
	response responses:
		(guard critical: [ aFetchRequest topics collect: [ :topic | self fetch: topic level: aFetchRequest isolationLevel ] ]).
	(response responses allSatisfy: [ :topic | topic partitions allSatisfy: [ :each | each records isEmpty ] ]) ifTrue: [
		(aFetchRequest maxWaitMs min: 20) milliSeconds wait ].
	^ response
]

{ #category : 'answering' }
KafkaFakeTopics >> fetch: aFetchTopic level: isolationLevel [
	"100 says that there is no topic with this id."

	| name |
	name := names detect: [ :each | (broker idOf: each) = aFetchTopic topicId ] ifNone: [ nil ].
	^ KafkaFetchResponseFetchableTopic new
		  topic: (name ifNil: [ '' ]);
		  topicId: aFetchTopic topicId;
		  partitions: (aFetchTopic partitions collect: [ :each |
						   name
							   ifNil: [
									   KafkaFetchResponsePartitionData new
										   partitionIndex: each partition;
										   errorCode: 100;
										   records: #[  ];
										   yourself ]
							   ifNotNil: [ self partition: each at: name -> each partition level: isolationLevel ] ]);
		  yourself
]

{ #category : 'initialization' }
KafkaFakeTopics >> initialize [

	super initialize.
	guard := Semaphore forMutualExclusion.
	batches := Dictionary new.
	starts := Dictionary new.
	epochs := Dictionary new.
	open := Dictionary new.
	aborted := Dictionary new.
	refusal := [ nil ].
	limit := SmallInteger maxVal
]

{ #category : 'private' }
KafkaFakeTopics >> keep: aByteArray at: aPlace size: count [
	"The broker writes the offset and the epoch of its leader into the batch. The checksum does not cover them."

	| start writer |
	start := self endOf: aPlace.
	writer := KafkaWriter new.
	writer
		int64: start;
		int32: (self epochOf: aPlace).
	aByteArray
		replaceFrom: 1
		to: 8
		with: writer bytes
		startingAt: 1.
	aByteArray
		replaceFrom: 13
		to: 16
		with: writer bytes
		startingAt: 9.
	(batches at: aPlace ifAbsentPut: [ OrderedCollection new ]) add: {
			start.
			(start + count).
			aByteArray.
			(self epochOf: aPlace) }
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

{ #category : 'leaders' }
KafkaFakeTopics >> metadataOf: aMetadataRequest partitions: count [
	"As from a real broker: all topics, or those with the names or the ids of the request."

	| response asked |
	asked := aMetadataRequest topics
		         ifNil: [ names ]
		         ifNotNil: [ :some |
		         names select: [ :name | some anySatisfy: [ :each | each name = name or: [ each topicId = (broker idOf: name) ] ] ] ].
	response := broker metadataOf: asked partitions: count.
	guard critical: [
			response topics do: [ :topic |
				topic partitions do: [ :each | each leaderEpoch: (self epochOf: topic name -> each partitionIndex) ] ] ].
	^ response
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
											  | place |
											  place := topic name -> each partitionIndex.
											  KafkaListOffsetsResponsePartition new
												  partitionIndex: each partitionIndex;
												  offset: (self offsetAt: each timestamp in: place level: aListOffsetsRequest isolationLevel);
												  leaderEpoch: (self epochOf: place);
												  yourself ]);
							 yourself ] ]).
	^ response
]

{ #category : 'answering' }
KafkaFakeTopics >> partition: aFetchPartition at: aPlace level: isolationLevel [
	"74 says that there is a newer leader than the client knows."

	| data offset code |
	offset := aFetchPartition fetchOffset.
	code := (refusal cull: aPlace key cull: aPlace value) ifNil: [
			        aFetchPartition currentLeaderEpoch < (self epochOf: aPlace)
				        ifTrue: [ 74 ]
				        ifFalse: [
						        (offset between: (self startOf: aPlace) and: (self endOf: aPlace))
							        ifTrue: [ 0 ]
							        ifFalse: [ 1 ] ] ].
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
		on: KafkaMetadataRequest
		do: [ :request | self metadataOf: request partitions: count ];
		on: KafkaFetchRequest
		do: [ :request | self fetch: request ];
		on: KafkaListOffsetsRequest
		do: [ :request | self offsets: request ];
		on: KafkaOffsetForLeaderEpochRequest
		do: [ :request | self endsOf: request ]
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
