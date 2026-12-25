"
I am the part OffsetCommitResponsePartition of KafkaOffsetCommitResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetCommitResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetCommitResponsePartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'errorCode'
	],
	#category : 'Kafka-Messages-OffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'OffsetCommit'
}

{ #category : 'accessing' }
KafkaOffsetCommitResponsePartition >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaOffsetCommitResponsePartition >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaOffsetCommitResponsePartition >> initialize [

	super initialize.
	partitionIndex := 0.
	errorCode := 0
]

{ #category : 'accessing' }
KafkaOffsetCommitResponsePartition >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaOffsetCommitResponsePartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaOffsetCommitResponsePartition >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	errorCode := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetCommitResponsePartition >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int16: errorCode.
	self writeTagsOn: aWriter version: version
]
