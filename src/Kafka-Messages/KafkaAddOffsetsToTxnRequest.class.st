"
I am the message AddOffsetsToTxnRequest of Apache Kafka, in the versions 0-4.

```
bytes := KafkaAddOffsetsToTxnRequest new bytesInVersion: 4.
KafkaAddOffsetsToTxnRequest fromBytes: bytes version: 4
```

KafkaCodeGenerator wrote me from protocol/messages/AddOffsetsToTxnRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddOffsetsToTxnRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'transactionalId',
		'producerId',
		'producerEpoch',
		'groupId'
	],
	#category : 'Kafka-Messages-AddOffsetsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddOffsetsToTxn'
}

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest class >> apiKey [

	^ 25
]

{ #category : 'versions' }
KafkaAddOffsetsToTxnRequest class >> newestVersion [

	^ 4
]

{ #category : 'versions' }
KafkaAddOffsetsToTxnRequest class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaAddOffsetsToTxnRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest class >> responseClass [

	^ KafkaAddOffsetsToTxnResponse
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> groupId [
	"The unique group identifier."

	^ groupId
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> groupId: anObject [

	groupId := anObject
]

{ #category : 'initialization' }
KafkaAddOffsetsToTxnRequest >> initialize [

	super initialize.
	transactionalId := ''.
	producerId := 0.
	producerEpoch := 0.
	groupId := ''
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> producerEpoch [
	"Current epoch associated with the producer id."

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> producerEpoch: anObject [

	producerEpoch := anObject
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> producerId [
	"Current producer id in use by the transactional id."

	^ producerId
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaAddOffsetsToTxnRequest >> readFrom: aReader version: version [

	transactionalId := aReader string.
	producerId := aReader int64.
	producerEpoch := aReader int16.
	groupId := aReader string.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> transactionalId [
	"The transactional id corresponding to the transaction."

	^ transactionalId
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnRequest >> transactionalId: anObject [

	transactionalId := anObject
]

{ #category : 'writing' }
KafkaAddOffsetsToTxnRequest >> writeOn: aWriter version: version [

	aWriter string: transactionalId.
	aWriter int64: producerId.
	aWriter int16: producerEpoch.
	aWriter string: groupId.
	self writeTagsOn: aWriter version: version
]
