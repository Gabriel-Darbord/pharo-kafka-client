"
I am the message AddOffsetsToTxnResponse of Apache Kafka, in the versions 0-4.

```
bytes := KafkaAddOffsetsToTxnResponse new bytesInVersion: 4.
KafkaAddOffsetsToTxnResponse fromBytes: bytes version: 4
```

KafkaCodeGenerator wrote me from protocol/messages/AddOffsetsToTxnResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddOffsetsToTxnResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'errorCode'
	],
	#category : 'Kafka-Messages-AddOffsetsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddOffsetsToTxn'
}

{ #category : 'versions' }
KafkaAddOffsetsToTxnResponse class >> newestVersion [

	^ 4
]

{ #category : 'versions' }
KafkaAddOffsetsToTxnResponse class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaAddOffsetsToTxnResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnResponse >> errorCode [
	"The response error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaAddOffsetsToTxnResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	errorCode := 0
]

{ #category : 'reading' }
KafkaAddOffsetsToTxnResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	errorCode := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnResponse >> throttleTimeMs [
	"Duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaAddOffsetsToTxnResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaAddOffsetsToTxnResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter int16: errorCode.
	self writeTagsOn: aWriter version: version
]
