"
I am the message RequestHeader of Apache Kafka, in the versions 1-2.

```
bytes := KafkaRequestHeader new bytesInVersion: 2.
KafkaRequestHeader fromBytes: bytes version: 2
```

KafkaCodeGenerator wrote me from protocol/messages/RequestHeader.json. Do not change me by hand.
"
Class {
	#name : 'KafkaRequestHeader',
	#superclass : 'KafkaMessage',
	#instVars : [
		'requestApiKey',
		'requestApiVersion',
		'correlationId',
		'clientId'
	],
	#category : 'Kafka-Messages-Shared',
	#package : 'Kafka-Messages',
	#tag : 'Shared'
}

{ #category : 'versions' }
KafkaRequestHeader class >> newestVersion [

	^ 2
]

{ #category : 'versions' }
KafkaRequestHeader class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaRequestHeader class >> oldestVersion [

	^ 1
]

{ #category : 'accessing' }
KafkaRequestHeader >> clientId [
	"The client ID string."

	^ clientId
]

{ #category : 'accessing' }
KafkaRequestHeader >> clientId: anObject [

	clientId := anObject
]

{ #category : 'accessing' }
KafkaRequestHeader >> correlationId [
	"The correlation ID of this request."

	^ correlationId
]

{ #category : 'accessing' }
KafkaRequestHeader >> correlationId: anObject [

	correlationId := anObject
]

{ #category : 'initialization' }
KafkaRequestHeader >> initialize [

	super initialize.
	requestApiKey := 0.
	requestApiVersion := 0.
	correlationId := 0.
	clientId := ''
]

{ #category : 'reading' }
KafkaRequestHeader >> readFrom: aReader version: version [

	requestApiKey := aReader int16.
	requestApiVersion := aReader int16.
	correlationId := aReader int32.
	clientId := aReader shortNullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaRequestHeader >> requestApiKey [
	"The API key of this request."

	^ requestApiKey
]

{ #category : 'accessing' }
KafkaRequestHeader >> requestApiKey: anObject [

	requestApiKey := anObject
]

{ #category : 'accessing' }
KafkaRequestHeader >> requestApiVersion [
	"The API version of this request."

	^ requestApiVersion
]

{ #category : 'accessing' }
KafkaRequestHeader >> requestApiVersion: anObject [

	requestApiVersion := anObject
]

{ #category : 'writing' }
KafkaRequestHeader >> writeOn: aWriter version: version [

	aWriter int16: requestApiKey.
	aWriter int16: requestApiVersion.
	aWriter int32: correlationId.
	aWriter shortNullableString: clientId.
	self writeTagsOn: aWriter version: version
]
