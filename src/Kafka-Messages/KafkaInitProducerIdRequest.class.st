"
I am the message InitProducerIdRequest of Apache Kafka, in the versions 0-6.

```
bytes := KafkaInitProducerIdRequest new bytesInVersion: 6.
KafkaInitProducerIdRequest fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/InitProducerIdRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaInitProducerIdRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'transactionalId',
		'transactionTimeoutMs',
		'producerId',
		'producerEpoch',
		'enable2Pc',
		'keepPreparedTxn'
	],
	#category : 'Kafka-Messages-InitProducerId',
	#package : 'Kafka-Messages',
	#tag : 'InitProducerId'
}

{ #category : 'accessing' }
KafkaInitProducerIdRequest class >> apiKey [

	^ 22
]

{ #category : 'versions' }
KafkaInitProducerIdRequest class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaInitProducerIdRequest class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaInitProducerIdRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest class >> responseClass [

	^ KafkaInitProducerIdResponse
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> enable2Pc [
	"True if the client wants to enable two-phase commit (2PC) protocol for transactions."

	^ enable2Pc
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> enable2Pc: anObject [

	enable2Pc := anObject
]

{ #category : 'initialization' }
KafkaInitProducerIdRequest >> initialize [

	super initialize.
	transactionalId := ''.
	transactionTimeoutMs := 0.
	producerId := -1.
	producerEpoch := -1.
	enable2Pc := false.
	keepPreparedTxn := false
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> keepPreparedTxn [
	"True if the client wants to keep the currently ongoing transaction instead of aborting it."

	^ keepPreparedTxn
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> keepPreparedTxn: anObject [

	keepPreparedTxn := anObject
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> producerEpoch [
	"The producer's current epoch. This will be checked against the producer epoch on the broker, and the request will return an error if they do not match."

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> producerEpoch: anObject [

	producerEpoch := anObject
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> producerId [
	"The producer id. This is used to disambiguate requests if a transactional id is reused following its expiration."

	^ producerId
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaInitProducerIdRequest >> readFrom: aReader version: version [

	transactionalId := aReader nullableString.
	transactionTimeoutMs := aReader int32.
	version >= 3 ifTrue: [ producerId := aReader int64 ].
	version >= 3 ifTrue: [ producerEpoch := aReader int16 ].
	version >= 6 ifTrue: [ enable2Pc := aReader boolean ].
	version >= 6 ifTrue: [ keepPreparedTxn := aReader boolean ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> transactionTimeoutMs [
	"The time in ms to wait before aborting idle transactions sent by this producer. This is only relevant if a TransactionalId has been defined."

	^ transactionTimeoutMs
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> transactionTimeoutMs: anObject [

	transactionTimeoutMs := anObject
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> transactionalId [
	"The transactional id, or null if the producer is not transactional."

	^ transactionalId
]

{ #category : 'accessing' }
KafkaInitProducerIdRequest >> transactionalId: anObject [

	transactionalId := anObject
]

{ #category : 'writing' }
KafkaInitProducerIdRequest >> writeOn: aWriter version: version [

	aWriter nullableString: transactionalId.
	aWriter int32: transactionTimeoutMs.
	version >= 3
		ifTrue: [ aWriter int64: producerId ]
		ifFalse: [ producerId = -1 ifFalse: [ self refuse: 'producerId' version: version ] ].
	version >= 3
		ifTrue: [ aWriter int16: producerEpoch ]
		ifFalse: [ producerEpoch = -1 ifFalse: [ self refuse: 'producerEpoch' version: version ] ].
	version >= 6
		ifTrue: [ aWriter boolean: enable2Pc ]
		ifFalse: [ enable2Pc ifTrue: [ self refuse: 'enable2Pc' version: version ] ].
	version >= 6
		ifTrue: [ aWriter boolean: keepPreparedTxn ]
		ifFalse: [ keepPreparedTxn ifTrue: [ self refuse: 'keepPreparedTxn' version: version ] ].
	self writeTagsOn: aWriter version: version
]
