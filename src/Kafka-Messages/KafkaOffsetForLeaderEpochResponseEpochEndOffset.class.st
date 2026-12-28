"
I am the part EpochEndOffset of KafkaOffsetForLeaderEpochResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetForLeaderEpochResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetForLeaderEpochResponseEpochEndOffset',
	#superclass : 'KafkaStruct',
	#instVars : [
		'errorCode',
		'partition',
		'leaderEpoch',
		'endOffset'
	],
	#category : 'Kafka-Messages-OffsetForLeaderEpoch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetForLeaderEpoch'
}

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> endOffset [
	"The end offset of the epoch."

	^ endOffset
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> endOffset: anObject [

	endOffset := anObject
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> errorCode [
	"The error code 0, or if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> initialize [

	super initialize.
	errorCode := 0.
	partition := 0.
	leaderEpoch := -1.
	endOffset := -1
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> leaderEpoch [
	"The leader epoch of the partition."

	^ leaderEpoch
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> leaderEpoch: anObject [

	leaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> partition [
	"The partition index."

	^ partition
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> partition: anObject [

	partition := anObject
]

{ #category : 'reading' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> readFrom: aReader version: version [

	errorCode := aReader int16.
	partition := aReader int32.
	leaderEpoch := aReader int32.
	endOffset := aReader int64.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetForLeaderEpochResponseEpochEndOffset >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter int32: partition.
	aWriter int32: leaderEpoch.
	aWriter int64: endOffset.
	self writeTagsOn: aWriter version: version
]
