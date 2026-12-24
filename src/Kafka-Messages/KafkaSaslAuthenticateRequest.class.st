"
I am the message SaslAuthenticateRequest of Apache Kafka, in the versions 0-2.

```
bytes := KafkaSaslAuthenticateRequest new bytesInVersion: 2.
KafkaSaslAuthenticateRequest fromBytes: bytes version: 2
```

KafkaCodeGenerator wrote me from protocol/messages/SaslAuthenticateRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaSaslAuthenticateRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'authBytes'
	],
	#category : 'Kafka-Messages-SaslAuthenticate',
	#package : 'Kafka-Messages',
	#tag : 'SaslAuthenticate'
}

{ #category : 'accessing' }
KafkaSaslAuthenticateRequest class >> apiKey [

	^ 36
]

{ #category : 'versions' }
KafkaSaslAuthenticateRequest class >> newestVersion [

	^ 2
]

{ #category : 'versions' }
KafkaSaslAuthenticateRequest class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaSaslAuthenticateRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaSaslAuthenticateRequest class >> responseClass [

	^ KafkaSaslAuthenticateResponse
]

{ #category : 'accessing' }
KafkaSaslAuthenticateRequest >> authBytes [
	"The SASL authentication bytes from the client, as defined by the SASL mechanism."

	^ authBytes
]

{ #category : 'accessing' }
KafkaSaslAuthenticateRequest >> authBytes: anObject [

	authBytes := anObject
]

{ #category : 'initialization' }
KafkaSaslAuthenticateRequest >> initialize [

	super initialize.
	authBytes := #[  ]
]

{ #category : 'reading' }
KafkaSaslAuthenticateRequest >> readFrom: aReader version: version [

	authBytes := aReader bytesValue.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaSaslAuthenticateRequest >> writeOn: aWriter version: version [

	aWriter bytesValue: authBytes.
	self writeTagsOn: aWriter version: version
]
