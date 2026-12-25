"
I am the message EndTxnRequest of Apache Kafka, in the versions 0-5.

```
bytes := KafkaEndTxnRequest new bytesInVersion: 5.
KafkaEndTxnRequest fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/EndTxnRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaEndTxnRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'transactionalId',
		'producerId',
		'producerEpoch',
		'committed'
	],
	#category : 'Kafka-Messages-EndTxn',
	#package : 'Kafka-Messages',
	#tag : 'EndTxn'
}

{ #category : 'accessing' }
KafkaEndTxnRequest class >> apiKey [

	^ 26
]

{ #category : 'versions' }
KafkaEndTxnRequest class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaEndTxnRequest class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaEndTxnRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaEndTxnRequest class >> responseClass [

	^ KafkaEndTxnResponse
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> committed [
	"True if the transaction was committed, false if it was aborted."

	^ committed
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> committed: anObject [

	committed := anObject
]

{ #category : 'initialization' }
KafkaEndTxnRequest >> initialize [

	super initialize.
	transactionalId := ''.
	producerId := 0.
	producerEpoch := 0.
	committed := false
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> producerEpoch [
	"The current epoch associated with the producer."

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> producerEpoch: anObject [

	producerEpoch := anObject
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> producerId [
	"The producer ID."

	^ producerId
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaEndTxnRequest >> readFrom: aReader version: version [

	transactionalId := aReader string.
	producerId := aReader int64.
	producerEpoch := aReader int16.
	committed := aReader boolean.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> transactionalId [
	"The ID of the transaction to end."

	^ transactionalId
]

{ #category : 'accessing' }
KafkaEndTxnRequest >> transactionalId: anObject [

	transactionalId := anObject
]

{ #category : 'writing' }
KafkaEndTxnRequest >> writeOn: aWriter version: version [

	aWriter string: transactionalId.
	aWriter int64: producerId.
	aWriter int16: producerEpoch.
	aWriter boolean: committed.
	self writeTagsOn: aWriter version: version
]
