"
I am the part TxnOffsetCommitResponsePartition of KafkaTxnOffsetCommitResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/TxnOffsetCommitResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaTxnOffsetCommitResponsePartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'errorCode'
	],
	#category : 'Kafka-Messages-TxnOffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'TxnOffsetCommit'
}

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponsePartition >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponsePartition >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaTxnOffsetCommitResponsePartition >> initialize [

	super initialize.
	partitionIndex := 0.
	errorCode := 0
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponsePartition >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponsePartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaTxnOffsetCommitResponsePartition >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	errorCode := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaTxnOffsetCommitResponsePartition >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int16: errorCode.
	self writeTagsOn: aWriter version: version
]
