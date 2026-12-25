"
I am what a broker sent at once for one partition. I give the records one by one, and unpack a batch only when its first record is needed.

I leave out what is not for the user: the marks that end a transaction, records before the place of the partition, because a broker always sends whole batches, and when only committed records are read those of a transaction that was given up. The broker says where such transactions begin, and a mark says where they end.

- version: of the KafkaConsumerPartition when I was asked for. When it has another one now, I give nothing;
- aborted: the transactions that were given up and are still to come, sorted by their first offset;
- abortedProducers: the producers with such a transaction at this place;
- batch, records, index: the batch of now, its records for the user, and the place of the last one that I gave;
- error: what to signal instead of records.
"
Class {
	#name : 'KafkaFetchedRecords',
	#superclass : 'Object',
	#instVars : [
		'partition',
		'version',
		'batches',
		'aborted',
		'abortedProducers',
		'readsCommitted',
		'records',
		'index',
		'error',
		'batch'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'instance creation' }
KafkaFetchedRecords class >> for: aKafkaConsumerPartition batches: batches [

	^ self new
		  setPartition: aKafkaConsumerPartition batches: batches;
		  yourself
]

{ #category : 'instance creation' }
KafkaFetchedRecords class >> for: aKafkaConsumerPartition error: aKafkaError [

	^ self new
		  setPartition: aKafkaConsumerPartition batches: #(  );
		  setError: aKafkaError;
		  yourself
]

{ #category : 'initialization' }
KafkaFetchedRecords >> initialize [

	super initialize.
	readsCommitted := false.
	abortedProducers := Set new.
	records := #(  ).
	index := 0
]

{ #category : 'private' }
KafkaFetchedRecords >> isForTheUser: aKafkaRecordBatch [

	readsCommitted ifTrue: [
			[ aborted isNotEmpty and: [ aborted first firstOffset <= aKafkaRecordBatch lastOffset ] ] whileTrue: [
				abortedProducers add: aborted removeFirst producerId ] ].
	aKafkaRecordBatch isControl ifTrue: [
			aKafkaRecordBatch isAbort ifTrue: [ abortedProducers remove: aKafkaRecordBatch producerId ifAbsent: [ ] ].
			^ false ].
	^ (aKafkaRecordBatch isTransactional and: [ abortedProducers includes: aKafkaRecordBatch producerId ]) not
]

{ #category : 'testing' }
KafkaFetchedRecords >> isObsolete [
	"The user has gone to another place, or the partition belongs to somebody else."

	^ version ~= partition version
]

{ #category : 'accessing' }
KafkaFetchedRecords >> leaderEpoch [
	"Of the batch of now."

	^ batch leaderEpoch
]

{ #category : 'private' }
KafkaFetchedRecords >> leaveBatch [

	batch ifNotNil: [ partition advanceTo: (batch lastOffset + 1 max: partition position) leaderEpoch: batch leaderEpoch ]
]

{ #category : 'initialization' }
KafkaFetchedRecords >> leaveOut: abortedTransactions [
	"Only committed records are read."

	readsCommitted := true.
	aborted := (abortedTransactions sorted: [ :each | each firstOffset ] ascending) asOrderedCollection
]

{ #category : 'reading' }
KafkaFetchedRecords >> next [
	"nil when I have no more. The partition goes on after each batch, also when nothing in it was for the user."

	[
		self isObsolete ifTrue: [ ^ nil ].
		error ifNotNil: [ error copy signal ].
		[ index < records size ] whileTrue: [
				| record |
				record := records at: (index := index + 1).
				record offset >= partition position ifTrue: [ ^ record ] ].
		self leaveBatch.
		batches isEmpty ] whileFalse: [ self takeBatch: batches removeFirst ].
	^ nil
]

{ #category : 'accessing' }
KafkaFetchedRecords >> partition [

	^ partition
]

{ #category : 'initialization' }
KafkaFetchedRecords >> setError: aKafkaError [

	error := aKafkaError
]

{ #category : 'initialization' }
KafkaFetchedRecords >> setPartition: aKafkaConsumerPartition batches: someBatches [

	partition := aKafkaConsumerPartition.
	version := aKafkaConsumerPartition version.
	batches := someBatches asOrderedCollection
]

{ #category : 'private' }
KafkaFetchedRecords >> takeBatch: aKafkaRecordBatch [

	batch := aKafkaRecordBatch.
	index := 0.
	records := (self isForTheUser: batch)
		           ifTrue: [ batch records ]
		           ifFalse: [ #(  ) ]
]
