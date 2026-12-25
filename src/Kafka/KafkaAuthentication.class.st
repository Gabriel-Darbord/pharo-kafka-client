"
I tell a broker who the client is, right after a connection was opened. The protocol for it is SASL, and each of my subclasses is a mechanism of it.

```
consumer settings authentication: (KafkaScramAuthentication sha512User: 'ana' password: 'secret')
```

A mechanism of your own needs #mechanism and #exchangeOver:.
"
Class {
	#name : 'KafkaAuthentication',
	#superclass : 'Object',
	#instVars : [
		'user',
		'password'
	],
	#category : 'Kafka-Security',
	#package : 'Kafka',
	#tag : 'Security'
}

{ #category : 'instance creation' }
KafkaAuthentication class >> user: aString password: anotherString [

	^ self new
		  setUser: aString password: anotherString;
		  yourself
]

{ #category : 'private' }
KafkaAuthentication >> agreeOver: aKafkaConnection [

	| request answer |
	request := KafkaSaslHandshakeRequest new.
	request mechanism: self mechanism.
	answer := aKafkaConnection ask: request.
	answer errorCode = 33 ifTrue: [
			KafkaNotSupported signal: ('The {1} does not know the authentication {2}. It knows {3}' format: {
						 aKafkaConnection broker.
						 self mechanism.
						 (', ' join: answer mechanisms) }) ].
	KafkaServerError signalCode: answer errorCode
]

{ #category : 'authenticating' }
KafkaAuthentication >> authenticate: aKafkaConnection [
	"Answers after how many milliseconds the broker wants to be told again, 0 for never."

	self agreeOver: aKafkaConnection.
	^ self exchangeOver: aKafkaConnection
]

{ #category : 'authenticating' }
KafkaAuthentication >> exchangeOver: aKafkaConnection [
	"Sends what the mechanism wants, with #send:over:. Answers the time of the last answer."

	^ self subclassResponsibility
]

{ #category : 'accessing' }
KafkaAuthentication >> mechanism [
	"The name that SASL has for me."

	^ self subclassResponsibility
]

{ #category : 'accessing' }
KafkaAuthentication >> password [

	^ password
]

{ #category : 'printing' }
KafkaAuthentication >> printOn: aStream [
	"Without the password."

	super printOn: aStream.
	aStream
		nextPutAll: ' for ';
		print: user
]

{ #category : 'private' }
KafkaAuthentication >> send: aString over: aKafkaConnection [

	| request answer |
	request := KafkaSaslAuthenticateRequest new.
	request authBytes: aString utf8Encoded.
	answer := aKafkaConnection ask: request.
	KafkaServerError signalCode: answer errorCode text: answer errorMessage.
	^ answer
]

{ #category : 'initialization' }
KafkaAuthentication >> setUser: aString password: anotherString [

	user := aString.
	password := anotherString
]

{ #category : 'accessing' }
KafkaAuthentication >> user [

	^ user
]
