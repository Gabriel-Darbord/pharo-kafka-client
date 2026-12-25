"
I am the message SaslHandshakeResponse of Apache Kafka, in the versions 0-1.

```
bytes := KafkaSaslHandshakeResponse new bytesInVersion: 1.
KafkaSaslHandshakeResponse fromBytes: bytes version: 1
```

KafkaCodeGenerator wrote me from protocol/messages/SaslHandshakeResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaSaslHandshakeResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'errorCode',
		'mechanisms'
	],
	#category : 'Kafka-Messages-SaslHandshake',
	#package : 'Kafka-Messages',
	#tag : 'SaslHandshake'
}

{ #category : 'versions' }
KafkaSaslHandshakeResponse class >> newestVersion [

	^ 1
]

{ #category : 'versions' }
KafkaSaslHandshakeResponse class >> oldestFlexibleVersion [

	^ nil
]

{ #category : 'versions' }
KafkaSaslHandshakeResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaSaslHandshakeResponse >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaSaslHandshakeResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaSaslHandshakeResponse >> initialize [

	super initialize.
	errorCode := 0.
	mechanisms := #(  )
]

{ #category : 'accessing' }
KafkaSaslHandshakeResponse >> mechanisms [
	"The mechanisms enabled in the server."

	^ mechanisms
]

{ #category : 'accessing' }
KafkaSaslHandshakeResponse >> mechanisms: anObject [

	mechanisms := anObject
]

{ #category : 'reading' }
KafkaSaslHandshakeResponse >> readFrom: aReader version: version [

	errorCode := aReader int16.
	mechanisms := aReader arrayOf: [ aReader string ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaSaslHandshakeResponse >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter array: mechanisms do: [ :each | aWriter string: each ].
	self writeTagsOn: aWriter version: version
]
