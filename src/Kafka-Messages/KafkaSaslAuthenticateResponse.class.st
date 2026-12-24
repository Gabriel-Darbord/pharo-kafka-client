"
I am the message SaslAuthenticateResponse of Apache Kafka, in the versions 0-2.

```
bytes := KafkaSaslAuthenticateResponse new bytesInVersion: 2.
KafkaSaslAuthenticateResponse fromBytes: bytes version: 2
```

KafkaCodeGenerator wrote me from protocol/messages/SaslAuthenticateResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaSaslAuthenticateResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'errorCode',
		'errorMessage',
		'authBytes',
		'sessionLifetimeMs'
	],
	#category : 'Kafka-Messages-SaslAuthenticate',
	#package : 'Kafka-Messages',
	#tag : 'SaslAuthenticate'
}

{ #category : 'versions' }
KafkaSaslAuthenticateResponse class >> newestVersion [

	^ 2
]

{ #category : 'versions' }
KafkaSaslAuthenticateResponse class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaSaslAuthenticateResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> authBytes [
	"The SASL authentication bytes from the server, as defined by the SASL mechanism."

	^ authBytes
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> authBytes: anObject [

	authBytes := anObject
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> errorMessage [
	"The error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'initialization' }
KafkaSaslAuthenticateResponse >> initialize [

	super initialize.
	errorCode := 0.
	errorMessage := ''.
	authBytes := #[  ].
	sessionLifetimeMs := 0
]

{ #category : 'reading' }
KafkaSaslAuthenticateResponse >> readFrom: aReader version: version [

	errorCode := aReader int16.
	errorMessage := aReader nullableString.
	authBytes := aReader bytesValue.
	version >= 1 ifTrue: [ sessionLifetimeMs := aReader int64 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> sessionLifetimeMs [
	"Number of milliseconds after which only re-authentication over the existing connection to create a new session can occur."

	^ sessionLifetimeMs
]

{ #category : 'accessing' }
KafkaSaslAuthenticateResponse >> sessionLifetimeMs: anObject [

	sessionLifetimeMs := anObject
]

{ #category : 'writing' }
KafkaSaslAuthenticateResponse >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter nullableString: errorMessage.
	aWriter bytesValue: authBytes.
	version >= 1 ifTrue: [ aWriter int64: sessionLifetimeMs ].
	self writeTagsOn: aWriter version: version
]
