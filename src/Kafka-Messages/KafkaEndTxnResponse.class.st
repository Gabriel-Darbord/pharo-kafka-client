"
I am the message EndTxnResponse of Apache Kafka, in the versions 0-5.

```
bytes := KafkaEndTxnResponse new bytesInVersion: 5.
KafkaEndTxnResponse fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/EndTxnResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaEndTxnResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'errorCode',
		'producerId',
		'producerEpoch'
	],
	#category : 'Kafka-Messages-EndTxn',
	#package : 'Kafka-Messages',
	#tag : 'EndTxn'
}

{ #category : 'versions' }
KafkaEndTxnResponse class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaEndTxnResponse class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaEndTxnResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaEndTxnResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	errorCode := 0.
	producerId := -1.
	producerEpoch := -1
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> producerEpoch [
	"The current epoch associated with the producer."

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> producerEpoch: anObject [

	producerEpoch := anObject
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> producerId [
	"The producer ID."

	^ producerId
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaEndTxnResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	errorCode := aReader int16.
	version >= 5 ifTrue: [ producerId := aReader int64 ].
	version >= 5 ifTrue: [ producerEpoch := aReader int16 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaEndTxnResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaEndTxnResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter int16: errorCode.
	version >= 5 ifTrue: [ aWriter int64: producerId ].
	version >= 5 ifTrue: [ aWriter int16: producerEpoch ].
	self writeTagsOn: aWriter version: version
]
