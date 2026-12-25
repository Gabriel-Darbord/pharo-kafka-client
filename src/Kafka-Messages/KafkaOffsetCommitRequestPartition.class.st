"
I am the part OffsetCommitRequestPartition of KafkaOffsetCommitRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetCommitRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetCommitRequestPartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'committedOffset',
		'committedLeaderEpoch',
		'committedMetadata'
	],
	#category : 'Kafka-Messages-OffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'OffsetCommit'
}

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> committedLeaderEpoch [
	"The leader epoch of this partition."

	^ committedLeaderEpoch
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> committedLeaderEpoch: anObject [

	committedLeaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> committedMetadata [
	"Any associated metadata the client wants to keep."

	^ committedMetadata
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> committedMetadata: anObject [

	committedMetadata := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> committedOffset [
	"The message offset to be committed."

	^ committedOffset
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> committedOffset: anObject [

	committedOffset := anObject
]

{ #category : 'initialization' }
KafkaOffsetCommitRequestPartition >> initialize [

	super initialize.
	partitionIndex := 0.
	committedOffset := 0.
	committedLeaderEpoch := -1.
	committedMetadata := ''
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestPartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaOffsetCommitRequestPartition >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	committedOffset := aReader int64.
	version >= 6 ifTrue: [ committedLeaderEpoch := aReader int32 ].
	committedMetadata := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetCommitRequestPartition >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int64: committedOffset.
	version >= 6 ifTrue: [ aWriter int32: committedLeaderEpoch ].
	aWriter nullableString: committedMetadata.
	self writeTagsOn: aWriter version: version
]
