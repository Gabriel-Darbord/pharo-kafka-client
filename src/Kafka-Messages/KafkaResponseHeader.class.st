"
I am the message ResponseHeader of Apache Kafka, in the versions 0-1.

```
bytes := KafkaResponseHeader new bytesInVersion: 1.
KafkaResponseHeader fromBytes: bytes version: 1
```

KafkaCodeGenerator wrote me from protocol/messages/ResponseHeader.json. Do not change me by hand.
"
Class {
	#name : 'KafkaResponseHeader',
	#superclass : 'KafkaMessage',
	#instVars : [
		'correlationId'
	],
	#category : 'Kafka-Messages-Shared',
	#package : 'Kafka-Messages',
	#tag : 'Shared'
}

{ #category : 'versions' }
KafkaResponseHeader class >> newestVersion [

	^ 1
]

{ #category : 'versions' }
KafkaResponseHeader class >> oldestFlexibleVersion [

	^ 1
]

{ #category : 'versions' }
KafkaResponseHeader class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaResponseHeader >> correlationId [
	"The correlation ID of this response."

	^ correlationId
]

{ #category : 'accessing' }
KafkaResponseHeader >> correlationId: anObject [

	correlationId := anObject
]

{ #category : 'initialization' }
KafkaResponseHeader >> initialize [

	super initialize.
	correlationId := 0
]

{ #category : 'reading' }
KafkaResponseHeader >> readFrom: aReader version: version [

	correlationId := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaResponseHeader >> writeOn: aWriter version: version [

	aWriter int32: correlationId.
	self writeTagsOn: aWriter version: version
]
