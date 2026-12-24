"
I am the message InitProducerIdResponse of Apache Kafka, in the versions 0-6.

```
bytes := KafkaInitProducerIdResponse new bytesInVersion: 6.
KafkaInitProducerIdResponse fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/InitProducerIdResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaInitProducerIdResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'errorCode',
		'producerId',
		'producerEpoch',
		'ongoingTxnProducerId',
		'ongoingTxnProducerEpoch'
	],
	#category : 'Kafka-Messages-InitProducerId',
	#package : 'Kafka-Messages',
	#tag : 'InitProducerId'
}

{ #category : 'versions' }
KafkaInitProducerIdResponse class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaInitProducerIdResponse class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaInitProducerIdResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaInitProducerIdResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	errorCode := 0.
	producerId := -1.
	producerEpoch := 0.
	ongoingTxnProducerId := -1.
	ongoingTxnProducerEpoch := -1
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> ongoingTxnProducerEpoch [
	"The epoch associated with the producer id for ongoing transaction when KeepPreparedTxn is used, -1 if there is no transaction ongoing."

	^ ongoingTxnProducerEpoch
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> ongoingTxnProducerEpoch: anObject [

	ongoingTxnProducerEpoch := anObject
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> ongoingTxnProducerId [
	"The producer id for ongoing transaction when KeepPreparedTxn is used, -1 if there is no transaction ongoing."

	^ ongoingTxnProducerId
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> ongoingTxnProducerId: anObject [

	ongoingTxnProducerId := anObject
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> producerEpoch [
	"The current epoch associated with the producer id."

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> producerEpoch: anObject [

	producerEpoch := anObject
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> producerId [
	"The current producer id."

	^ producerId
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaInitProducerIdResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	errorCode := aReader int16.
	producerId := aReader int64.
	producerEpoch := aReader int16.
	version >= 6 ifTrue: [ ongoingTxnProducerId := aReader int64 ].
	version >= 6 ifTrue: [ ongoingTxnProducerEpoch := aReader int16 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaInitProducerIdResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaInitProducerIdResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter int16: errorCode.
	aWriter int64: producerId.
	aWriter int16: producerEpoch.
	version >= 6
		ifTrue: [ aWriter int64: ongoingTxnProducerId ]
		ifFalse: [ ongoingTxnProducerId = -1 ifFalse: [ self refuse: 'ongoingTxnProducerId' version: version ] ].
	version >= 6
		ifTrue: [ aWriter int16: ongoingTxnProducerEpoch ]
		ifFalse: [ ongoingTxnProducerEpoch = -1 ifFalse: [ self refuse: 'ongoingTxnProducerEpoch' version: version ] ].
	self writeTagsOn: aWriter version: version
]
