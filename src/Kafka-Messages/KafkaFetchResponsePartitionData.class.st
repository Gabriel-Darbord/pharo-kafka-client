"
I am the part PartitionData of KafkaFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponsePartitionData',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'errorCode',
		'highWatermark',
		'lastStableOffset',
		'logStartOffset',
		'divergingEpoch',
		'currentLeader',
		'snapshotId',
		'abortedTransactions',
		'preferredReadReplica',
		'records'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> abortedTransactions [
	"The aborted transactions."

	^ abortedTransactions
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> abortedTransactions: anObject [

	abortedTransactions := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> currentLeader [
	"The current leader of the partition."

	^ currentLeader
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> currentLeader: anObject [

	currentLeader := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> divergingEpoch [
	"In case divergence is detected based on the `LastFetchedEpoch` and `FetchOffset` in the request, this field indicates the largest epoch and its end offset such that subsequent records are known to diverge."

	^ divergingEpoch
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> divergingEpoch: anObject [

	divergingEpoch := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> errorCode [
	"The error code, or 0 if there was no fetch error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> highWatermark [
	"The current high water mark."

	^ highWatermark
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> highWatermark: anObject [

	highWatermark := anObject
]

{ #category : 'initialization' }
KafkaFetchResponsePartitionData >> initialize [

	super initialize.
	partitionIndex := 0.
	errorCode := 0.
	highWatermark := 0.
	lastStableOffset := -1.
	logStartOffset := -1.
	divergingEpoch := KafkaFetchResponseEpochEndOffset new.
	currentLeader := KafkaFetchResponseLeaderIdAndEpoch new.
	snapshotId := KafkaFetchResponseSnapshotId new.
	abortedTransactions := #(  ).
	preferredReadReplica := -1
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> lastStableOffset [
	"The last stable offset (or LSO) of the partition. This is the last offset such that the state of all transactional records prior to this offset have been decided (ABORTED or COMMITTED)."

	^ lastStableOffset
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> lastStableOffset: anObject [

	lastStableOffset := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> logStartOffset [
	"The current log start offset."

	^ logStartOffset
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> logStartOffset: anObject [

	logStartOffset := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> preferredReadReplica [
	"The preferred read replica for the consumer to use on its next fetch request."

	^ preferredReadReplica
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> preferredReadReplica: anObject [

	preferredReadReplica := anObject
]

{ #category : 'reading' }
KafkaFetchResponsePartitionData >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	errorCode := aReader int16.
	highWatermark := aReader int64.
	lastStableOffset := aReader int64.
	version >= 5 ifTrue: [ logStartOffset := aReader int64 ].
	abortedTransactions := aReader nullableArrayOf: [ KafkaFetchResponseAbortedTransaction readFrom: aReader version: version ].
	version >= 11 ifTrue: [ preferredReadReplica := aReader int32 ].
	records := aReader nullableBytesValue.
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaFetchResponsePartitionData >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 12 ]) ifTrue: [
		divergingEpoch := KafkaFetchResponseEpochEndOffset readFrom: aReader version: version.
		^ true ].
	(tag = 1 and: [ version >= 12 ]) ifTrue: [
		currentLeader := KafkaFetchResponseLeaderIdAndEpoch readFrom: aReader version: version.
		^ true ].
	(tag = 2 and: [ version >= 12 ]) ifTrue: [
		snapshotId := KafkaFetchResponseSnapshotId readFrom: aReader version: version.
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> records [
	"The record data."

	^ records
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> records: anObject [

	records := anObject
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> snapshotId [
	"In the case of fetching an offset less than the LogStartOffset, this is the end offset and epoch that should be used in the FetchSnapshot request."

	^ snapshotId
]

{ #category : 'accessing' }
KafkaFetchResponsePartitionData >> snapshotId: anObject [

	snapshotId := anObject
]

{ #category : 'writing' }
KafkaFetchResponsePartitionData >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int16: errorCode.
	aWriter int64: highWatermark.
	aWriter int64: lastStableOffset.
	version >= 5 ifTrue: [ aWriter int64: logStartOffset ].
	aWriter nullableArray: abortedTransactions do: [ :each | each writeOn: aWriter version: version ].
	version >= 11
		ifTrue: [ aWriter int32: preferredReadReplica ]
		ifFalse: [ preferredReadReplica = -1 ifFalse: [ self refuse: 'preferredReadReplica' version: version ] ].
	aWriter nullableBytesValue: records.
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaFetchResponsePartitionData >> writeTagsInto: fields version: version [

	version >= 12
		ifTrue: [ divergingEpoch = KafkaFetchResponseEpochEndOffset new ifFalse: [ self tag: 0 into: fields with: [ :writer | divergingEpoch writeOn: writer version: version ] ] ]
		ifFalse: [ divergingEpoch = KafkaFetchResponseEpochEndOffset new ifFalse: [ self refuse: 'divergingEpoch' version: version ] ].
	version >= 12
		ifTrue: [ currentLeader = KafkaFetchResponseLeaderIdAndEpoch new ifFalse: [ self tag: 1 into: fields with: [ :writer | currentLeader writeOn: writer version: version ] ] ]
		ifFalse: [ currentLeader = KafkaFetchResponseLeaderIdAndEpoch new ifFalse: [ self refuse: 'currentLeader' version: version ] ].
	version >= 12
		ifTrue: [ snapshotId = KafkaFetchResponseSnapshotId new ifFalse: [ self tag: 2 into: fields with: [ :writer | snapshotId writeOn: writer version: version ] ] ]
		ifFalse: [ snapshotId = KafkaFetchResponseSnapshotId new ifFalse: [ self refuse: 'snapshotId' version: version ] ]
]
