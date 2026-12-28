"
I ask the brokers for records before the user of a KafkaConsumer needs them.

Each broker has at most one question of mine at a time, for all the partitions that it leads and that have room. It waits a moment when it has nothing new. For one partition I keep at most two answers, so the memory stays bounded when the user is slow.

A partition with a new leader waits until the consumer has compared its place with the log of this leader. See KafkaConsumer>>#checkPlaces.

- news: signaled when there is something for the user;
- partitions: the KafkaConsumerPartition objects that I ask for;
- chunks: the KafkaFetchedRecords that wait for the user, the oldest first;
- current: the one that the user reads now;
- busy: the connections with a question on its way;
- missing: how many partitions have no place;
- checkedMetadata: the metadata whose leaders the places were compared with, nil when a place is new.
"
Class {
	#name : 'KafkaFetcher',
	#superclass : 'KafkaLeaderClient',
	#instVars : [
		'consumer',
		'news',
		'partitions',
		'chunks',
		'current',
		'busy',
		'missing',
		'checkedMetadata'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'instance creation' }
KafkaFetcher class >> for: aKafkaConsumer news: aSemaphore [

	^ self new
		  setConsumer: aKafkaConsumer news: aSemaphore;
		  yourself
]

{ #category : 'reading' }
KafkaFetcher >> advancePast: aKafkaRecord [
	"The user is done with it. It came from the chunk of now."

	(current isNotNil and: [ current isObsolete not ]) ifTrue: [
		current partition advanceTo: aKafkaRecord offset + 1 leaderEpoch: current leaderEpoch ]
]

{ #category : 'answers' }
KafkaFetcher >> answersIn: aKafkaPromise [
	"From the key of a partition to the answer for it."

	| answers metadata |
	answers := Dictionary new.
	metadata := cluster knownMetadata.
	aKafkaPromise value ifNotNil: [ :response |
			response responses do: [ :topic |
					| name |
					name := topic topic ifEmpty: [ metadata nameOfTopic: topic topicId ifAbsent: [ nil ] ].
					topic partitions do: [ :each | answers at: name -> each partitionIndex put: each ] ] ].
	^ answers
]

{ #category : 'answers' }
KafkaFetcher >> batchesIn: aPartitionData for: aKafkaConsumerPartition [
	"The broker cuts its answer at a size, and may cut the last batch of a partition. It never cuts the first one: it sends that whole, or nothing for this partition. The partition then comes first the next time, because it waits the longest. So a first batch that is not whole is damaged.

The batches before a damaged one are good. The next answer begins with the damaged one, and then it is an error."

	| batches |
	batches := OrderedCollection new.
	[
		KafkaRecordBatch
			allIn: aPartitionData records
			topic: aKafkaConsumerPartition topic
			partition: aKafkaConsumerPartition partition
			do: [ :each |
					each maximumUnpackedSize: consumer maximumUnpackedSize.
					batches add: each ] ]
		on: KafkaError
		do: [ :error | batches ifEmpty: [ error pass ] ].
	^ batches
]

{ #category : 'reading' }
KafkaFetcher >> currentPartition [

	^ current partition
]

{ #category : 'private' }
KafkaFetcher >> finishCurrent [

	current ifNil: [ ^ self ].
	guard critical: [ current isObsolete ifFalse: [ current partition removeChunk ] ].
	current := nil.
	wakeup signal
]

{ #category : 'private' }
KafkaFetcher >> giveUpCurrentBecause: aKafkaError [
	"The partition begins again at its place, so nothing is left out in silence."

	| partition |
	partition := current partition.
	current := nil.
	aKafkaError isOffsetOutOfRange ifTrue: [
			self leaveRange: partition.
			^ nil ].
	self restart: partition.
	aKafkaError copy signal
]

{ #category : 'initialization' }
KafkaFetcher >> initialize [

	super initialize.
	partitions := OrderedCollection new.
	chunks := OrderedCollection new.
	busy := Set new.
	missing := 0
]

{ #category : 'private' }
KafkaFetcher >> isChecked: aKafkaConsumerPartition [
	"When not, the consumer does it the next time that the user wants a record."

	^ aKafkaConsumerPartition checkedEpoch isNotNil and: [
			  (cluster knownMetadata leaderEpochOf: aKafkaConsumerPartition partition in: aKafkaConsumerPartition topic)
			  = aKafkaConsumerPartition checkedEpoch ]
]

{ #category : 'testing' }
KafkaFetcher >> isMissingChecks [
	"Whether a partition can have a leader whose log was not compared with its place. Asked before each record."

	^ checkedMetadata ~~ cluster knownMetadata
]

{ #category : 'testing' }
KafkaFetcher >> isMissingPlaces [
	"Whether the consumer has to find out where to read a partition. Asked before each record, so it is only counted when it can have changed."

	^ missing > 0
]

{ #category : 'reading' }
KafkaFetcher >> leaveRange: aKafkaConsumerPartition [
	"Its place, and the one that the group knows, are of no use any more."

	guard critical: [
			aKafkaConsumerPartition leaveRange.
			self notePlaces ]
]

{ #category : 'reading' }
KafkaFetcher >> move: aKafkaConsumerPartition to: anIntegerOrNil [
	"nil when the consumer has to find the place. Nobody knows which leader wrote the record before it."

	self move: aKafkaConsumerPartition to: anIntegerOrNil leaderEpoch: -1
]

{ #category : 'reading' }
KafkaFetcher >> move: aKafkaConsumerPartition to: anIntegerOrNil leaderEpoch: anotherInteger [

	guard critical: [
			aKafkaConsumerPartition moveTo: anIntegerOrNil leaderEpoch: anotherInteger.
			self notePlaces ].
	wakeup signal
]

{ #category : 'reading' }
KafkaFetcher >> nextRecord [
	"nil when there is none now. A place that the broker does not have any more is no error: the consumer looks for another one."

	[
		| record |
		self takeCurrent ifNil: [ ^ nil ].
		record := [ current next ]
			          on: KafkaError
			          do: [ :error | self giveUpCurrentBecause: error ].
		record ifNotNil: [ ^ record ].
		self finishCurrent ] repeat
]

{ #category : 'reading' }
KafkaFetcher >> noteChecked: somePartitions in: aKafkaMetadata [
	"The leaders have the records before these places, so they can be asked for more. While a partition is ahead of the metadata, there is still something to check."

	guard critical: [
			somePartitions do: [ :each | each noteCheckedIn: aKafkaMetadata ].
			checkedMetadata := (partitions anySatisfy: [ :each | each isNewerThan: aKafkaMetadata ]) ifFalse: [ aKafkaMetadata ] ].
	wakeup signal
]

{ #category : 'private' }
KafkaFetcher >> noteError: aKafkaError for: aKafkaConsumerPartition [
	"I try again until it works."

	
]

{ #category : 'private' }
KafkaFetcher >> notePlaces [
	"Under the guard, after a place has changed."

	missing := partitions count: [ :each | each hasPosition not ].
	checkedMetadata := nil
]

{ #category : 'accessing' }
KafkaFetcher >> partitionStates [

	^ partitions
]

{ #category : 'accessing' }
KafkaFetcher >> partitions [

	^ guard critical: [ partitions asArray ]
]

{ #category : 'accessing' }
KafkaFetcher >> partitions: aCollection [

	guard critical: [
			partitions := aCollection asOrderedCollection.
			self notePlaces ].
	wakeup signal
]

{ #category : 'reading' }
KafkaFetcher >> partitionsToCheckIn: aKafkaMetadata [
	"Those with a place and with another leader than before."

	^ self partitions select: [ :each |
			  each hasPosition and: [
				  (aKafkaMetadata leaderEpochOf: each partition in: each topic)
					  ifNil: [ false ]
					  ifNotNil: [ :epoch | epoch ~= each checkedEpoch ] ] ]
]

{ #category : 'private' }
KafkaFetcher >> questionFor: aKafkaConsumerPartition [
	"Another leader than the one that was checked refuses it."

	^ KafkaFetchRequestPartition new
		  partition: aKafkaConsumerPartition partition;
		  fetchOffset: aKafkaConsumerPartition fetchOffset;
		  currentLeaderEpoch: aKafkaConsumerPartition checkedEpoch;
		  partitionMaxBytes: consumer maximumPartitionBytes;
		  yourself
]

{ #category : 'sending' }
KafkaFetcher >> requestFor: pairs waiting: aDuration [

	| topics request metadata |
	metadata := cluster knownMetadata.
	topics := OrderedDictionary new.
	pairs do: [ :each | (topics at: each key topic ifAbsentPut: [ OrderedCollection new ]) add: (self questionFor: each key) ].
	request := KafkaFetchRequest new.
	^ request
		  maxWaitMs: aDuration asMilliSeconds;
		  minBytes: consumer minimumBytes;
		  maxBytes: consumer maximumBytes;
		  isolationLevel: consumer isolationLevel;
		  topics: (topics associations collect: [ :each |
						   KafkaFetchRequestTopic new
							   topic: each key;
							   topicId: (metadata topicNamed: each key) id;
							   partitions: each value;
							   yourself ]);
		  yourself
]

{ #category : 'reading' }
KafkaFetcher >> restart: aKafkaConsumerPartition [
	"From its place. What was asked for before is dropped."

	self move: aKafkaConsumerPartition to: aKafkaConsumerPartition position leaderEpoch: aKafkaConsumerPartition leaderEpoch
]

{ #category : 'accessing' }
KafkaFetcher >> role [

	^ #fetch
]

{ #category : 'sending' }
KafkaFetcher >> send: pairs over: aKafkaConnection [

	| wait promise |
	wait := self waitingTime.
	promise := [
		           aKafkaConnection
			           send: (self requestFor: pairs waiting: wait)
			           version: (aKafkaConnection versionFor: KafkaFetchRequest)
			           within: cluster settings requestTimeout + wait ]
		           on: KafkaError
		           do: [ :error | KafkaPromise failed: error ].
	promise whenDone: [
			self takeAnswer: promise for: pairs.
			guard critical: [ busy remove: aKafkaConnection ifAbsent: [ ] ].
			wakeup signal.
			news signal ]
]

{ #category : 'initialization' }
KafkaFetcher >> setConsumer: aKafkaConsumer news: aSemaphore [

	consumer := aKafkaConsumer.
	cluster := aKafkaConsumer cluster.
	news := aSemaphore
]

{ #category : 'running' }
KafkaFetcher >> stopBecause: aKafkaError [

	super stopBecause: aKafkaError.
	news signal
]

{ #category : 'answers' }
KafkaFetcher >> take: aKafkaError asFailureOf: aKafkaConsumerPartition [
	"An error that can not be tried again waits for its turn after the records that came before."

	aKafkaConsumerPartition failFetch.
	self postpone: aKafkaConsumerPartition after: aKafkaError attempts: aKafkaConsumerPartition failures.
	aKafkaError isRetriable ifTrue: [ ^ self ].
	aKafkaConsumerPartition addChunkUpTo: aKafkaConsumerPartition fetchOffset.
	chunks add: (KafkaFetchedRecords for: aKafkaConsumerPartition error: aKafkaError)
]

{ #category : 'answers' }
KafkaFetcher >> take: aPartitionData for: aKafkaConsumerPartition [
	"Answers nil, or an error."

	| batches chunk |
	aPartitionData errorCode = 0 ifFalse: [ ^ KafkaServerError code: aPartitionData errorCode ].
	aKafkaConsumerPartition highWatermark: (consumer readsCommitted
			 ifTrue: [ aPartitionData lastStableOffset ]
			 ifFalse: [ aPartitionData highWatermark ]).
	aPartitionData records isEmptyOrNil ifTrue: [ ^ nil ].
	batches := [ self batchesIn: aPartitionData for: aKafkaConsumerPartition ]
		           on: KafkaError
		           do: [ :error | ^ error ].
	batches ifEmpty: [ ^ nil ].
	chunk := KafkaFetchedRecords for: aKafkaConsumerPartition batches: batches.
	consumer readsCommitted ifTrue: [ chunk leaveOut: (aPartitionData abortedTransactions ifNil: [ #(  ) ]) ].
	aKafkaConsumerPartition addChunkUpTo: batches last lastOffset + 1.
	chunks add: chunk.
	^ nil
]

{ #category : 'answers' }
KafkaFetcher >> takeAnswer: aKafkaPromise for: pairs [
	"In the process that reads the connection."

	| answers |
	answers := self answersIn: aKafkaPromise.
	guard critical: [
			pairs do: [ :each |
					each key version = each value ifTrue: [
							| error |
							error := aKafkaPromise error ifNil: [
								         answers
									         at: each key key
									         ifPresent: [ :answer | self take: answer for: each key ]
									         ifAbsent: [ KafkaServerError code: 100 ] ].
							error ifNil: [ each key endFetch ] ifNotNil: [ self take: error asFailureOf: each key ] ] ] ]
]

{ #category : 'private' }
KafkaFetcher >> takeCurrent [

	^ current ifNil: [ current := guard critical: [ chunks ifNotEmpty: [ chunks removeFirst ] ifEmpty: [ nil ] ] ]
]

{ #category : 'private' }
KafkaFetcher >> takePartitionsAt: now [
	"Answers a dictionary, from a connection to associations of a partition and its version."

	| ready |
	ready := OrderedDictionary new.
	(partitions sorted: #servedAt ascending) do: [ :each |
			(each isFetchableAt: now) ifTrue: [
					(self connectionFor: each) ifNotNil: [ :connection |
							(self isChecked: each)
								ifFalse: [ news signal ]
								ifTrue: [
										(busy includes: connection) ifFalse: [
												each beginFetch.
												(ready at: connection ifAbsentPut: [ OrderedCollection new ]) add: each -> each version ] ] ] ] ].
	busy addAll: ready keys.
	^ ready
]

{ #category : 'private' }
KafkaFetcher >> waitingTime [
	"How long a broker may wait when it has nothing new. A partition is not asked for while enough of its records wait for the user. It must not wait long when the user comes to the end of them."

	^ (guard critical: [ partitions anySatisfy: [ :each | each hasChunks ] ])
		  ifTrue: [ consumer maximumWait min: 50 milliSeconds ]
		  ifFalse: [ consumer maximumWait ]
]

{ #category : 'running' }
KafkaFetcher >> work [

	| now requests |
	(guard critical: [ partitions isEmpty ]) ifTrue: [ ^ nil ].
	self lookAtConnections.
	now := Time millisecondClockValue.
	requests := guard critical: [ self takePartitionsAt: now ].
	requests keysAndValuesDo: [ :connection :pairs | self send: pairs over: connection ].
	^ guard critical: [ self millisecondsUntil: (partitions collect: [ :each | each nextFetchTime ]) from: now ]
]
