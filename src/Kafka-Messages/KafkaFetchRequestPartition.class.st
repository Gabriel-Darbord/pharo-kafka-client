"
I am the part FetchPartition of KafkaFetchRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchRequestPartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partition',
		'currentLeaderEpoch',
		'fetchOffset',
		'lastFetchedEpoch',
		'logStartOffset',
		'partitionMaxBytes',
		'replicaDirectoryId',
		'highWatermark'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'accessing' }
KafkaFetchRequestPartition >> currentLeaderEpoch [
	"The current leader epoch of the partition."

	^ currentLeaderEpoch
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> currentLeaderEpoch: anObject [

	currentLeaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> fetchOffset [
	"The message offset."

	^ fetchOffset
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> fetchOffset: anObject [

	fetchOffset := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> highWatermark [
	"The high-watermark known by the replica. -1 if the high-watermark is not known and 9223372036854775807 if the feature is not supported."

	^ highWatermark
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> highWatermark: anObject [

	highWatermark := anObject
]

{ #category : 'initialization' }
KafkaFetchRequestPartition >> initialize [

	super initialize.
	partition := 0.
	currentLeaderEpoch := -1.
	fetchOffset := 0.
	lastFetchedEpoch := -1.
	logStartOffset := -1.
	partitionMaxBytes := 0.
	replicaDirectoryId := UUID nilUUID.
	highWatermark := 9223372036854775807
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> lastFetchedEpoch [
	"The epoch of the last fetched record or -1 if there is none."

	^ lastFetchedEpoch
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> lastFetchedEpoch: anObject [

	lastFetchedEpoch := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> logStartOffset [
	"The earliest available offset of the follower replica. The field is only used when the request is sent by the follower."

	^ logStartOffset
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> logStartOffset: anObject [

	logStartOffset := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> partition [
	"The partition index."

	^ partition
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> partition: anObject [

	partition := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> partitionMaxBytes [
	"The maximum bytes to fetch from this partition. See KIP-74 for cases where this limit may not be honored."

	^ partitionMaxBytes
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> partitionMaxBytes: anObject [

	partitionMaxBytes := anObject
]

{ #category : 'reading' }
KafkaFetchRequestPartition >> readFrom: aReader version: version [

	partition := aReader int32.
	version >= 9 ifTrue: [ currentLeaderEpoch := aReader int32 ].
	fetchOffset := aReader int64.
	version >= 12 ifTrue: [ lastFetchedEpoch := aReader int32 ].
	version >= 5 ifTrue: [ logStartOffset := aReader int64 ].
	partitionMaxBytes := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaFetchRequestPartition >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 17 ]) ifTrue: [
		replicaDirectoryId := aReader uuid.
		^ true ].
	(tag = 1 and: [ version >= 18 ]) ifTrue: [
		highWatermark := aReader int64.
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> replicaDirectoryId [
	"The directory id of the follower fetching."

	^ replicaDirectoryId
]

{ #category : 'accessing' }
KafkaFetchRequestPartition >> replicaDirectoryId: anObject [

	replicaDirectoryId := anObject
]

{ #category : 'writing' }
KafkaFetchRequestPartition >> writeOn: aWriter version: version [

	aWriter int32: partition.
	version >= 9 ifTrue: [ aWriter int32: currentLeaderEpoch ].
	aWriter int64: fetchOffset.
	version >= 12
		ifTrue: [ aWriter int32: lastFetchedEpoch ]
		ifFalse: [ lastFetchedEpoch = -1 ifFalse: [ self refuse: 'lastFetchedEpoch' version: version ] ].
	version >= 5 ifTrue: [ aWriter int64: logStartOffset ].
	aWriter int32: partitionMaxBytes.
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaFetchRequestPartition >> writeTagsInto: fields version: version [

	version >= 17 ifTrue: [ replicaDirectoryId = UUID nilUUID ifFalse: [ self tag: 0 into: fields with: [ :writer | writer uuid: replicaDirectoryId ] ] ].
	version >= 18 ifTrue: [ highWatermark = 9223372036854775807 ifFalse: [ self tag: 1 into: fields with: [ :writer | writer int64: highWatermark ] ] ]
]
