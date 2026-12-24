"
I am the part AddPartitionsToTxnPartitionResult of KafkaAddPartitionsToTxnResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/AddPartitionsToTxnResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddPartitionsToTxnResponsePartitionResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'partitionErrorCode'
	],
	#category : 'Kafka-Messages-AddPartitionsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddPartitionsToTxn'
}

{ #category : 'initialization' }
KafkaAddPartitionsToTxnResponsePartitionResult >> initialize [

	super initialize.
	partitionIndex := 0.
	partitionErrorCode := 0
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponsePartitionResult >> partitionErrorCode [
	"The response error code."

	^ partitionErrorCode
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponsePartitionResult >> partitionErrorCode: anObject [

	partitionErrorCode := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponsePartitionResult >> partitionIndex [
	"The partition indexes."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponsePartitionResult >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaAddPartitionsToTxnResponsePartitionResult >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	partitionErrorCode := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaAddPartitionsToTxnResponsePartitionResult >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int16: partitionErrorCode.
	self writeTagsOn: aWriter version: version
]
