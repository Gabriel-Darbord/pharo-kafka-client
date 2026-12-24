"
I am the part TxnOffsetCommitRequestPartition of KafkaTxnOffsetCommitRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/TxnOffsetCommitRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaTxnOffsetCommitRequestPartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'committedOffset',
		'committedLeaderEpoch',
		'committedMetadata'
	],
	#category : 'Kafka-Messages-TxnOffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'TxnOffsetCommit'
}

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> committedLeaderEpoch [
	"The leader epoch of the last consumed record."

	^ committedLeaderEpoch
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> committedLeaderEpoch: anObject [

	committedLeaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> committedMetadata [
	"Any associated metadata the client wants to keep."

	^ committedMetadata
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> committedMetadata: anObject [

	committedMetadata := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> committedOffset [
	"The message offset to be committed."

	^ committedOffset
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> committedOffset: anObject [

	committedOffset := anObject
]

{ #category : 'initialization' }
KafkaTxnOffsetCommitRequestPartition >> initialize [

	super initialize.
	partitionIndex := 0.
	committedOffset := 0.
	committedLeaderEpoch := -1.
	committedMetadata := ''
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> partitionIndex [
	"The index of the partition within the topic."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestPartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaTxnOffsetCommitRequestPartition >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	committedOffset := aReader int64.
	version >= 2 ifTrue: [ committedLeaderEpoch := aReader int32 ].
	committedMetadata := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaTxnOffsetCommitRequestPartition >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int64: committedOffset.
	version >= 2 ifTrue: [ aWriter int32: committedLeaderEpoch ].
	aWriter nullableString: committedMetadata.
	self writeTagsOn: aWriter version: version
]
