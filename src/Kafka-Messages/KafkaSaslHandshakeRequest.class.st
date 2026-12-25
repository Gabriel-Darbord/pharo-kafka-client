"
I am the message SaslHandshakeRequest of Apache Kafka, in the versions 0-1.

```
bytes := KafkaSaslHandshakeRequest new bytesInVersion: 1.
KafkaSaslHandshakeRequest fromBytes: bytes version: 1
```

KafkaCodeGenerator wrote me from protocol/messages/SaslHandshakeRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaSaslHandshakeRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'mechanism'
	],
	#category : 'Kafka-Messages-SaslHandshake',
	#package : 'Kafka-Messages',
	#tag : 'SaslHandshake'
}

{ #category : 'accessing' }
KafkaSaslHandshakeRequest class >> apiKey [

	^ 17
]

{ #category : 'versions' }
KafkaSaslHandshakeRequest class >> newestVersion [

	^ 1
]

{ #category : 'versions' }
KafkaSaslHandshakeRequest class >> oldestFlexibleVersion [

	^ nil
]

{ #category : 'versions' }
KafkaSaslHandshakeRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaSaslHandshakeRequest class >> responseClass [

	^ KafkaSaslHandshakeResponse
]

{ #category : 'initialization' }
KafkaSaslHandshakeRequest >> initialize [

	super initialize.
	mechanism := ''
]

{ #category : 'accessing' }
KafkaSaslHandshakeRequest >> mechanism [
	"The SASL mechanism chosen by the client."

	^ mechanism
]

{ #category : 'accessing' }
KafkaSaslHandshakeRequest >> mechanism: anObject [

	mechanism := anObject
]

{ #category : 'reading' }
KafkaSaslHandshakeRequest >> readFrom: aReader version: version [

	mechanism := aReader string.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaSaslHandshakeRequest >> writeOn: aWriter version: version [

	aWriter string: mechanism.
	self writeTagsOn: aWriter version: version
]
