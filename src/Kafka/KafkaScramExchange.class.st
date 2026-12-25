"
I am one conversation of a KafkaScramAuthentication with a broker. The names are those of RFC 5802.

```
exchange := KafkaScramExchange for: authentication.
exchange firstMessage. ""n,,n=ana,r=...""
exchange finalMessageAfter: 'r=...,s=...,i=4096'.
exchange verify: 'v=...'
```

- nonce: a text that nobody can guess, used once;
- serverNonce: mine with the one of the broker behind it;
- salt, iterations: how the broker keeps the password;
- authMessage: all that was said, which both sides sign.
"
Class {
	#name : 'KafkaScramExchange',
	#superclass : 'Object',
	#instVars : [
		'authentication',
		'nonce',
		'firstMessage',
		'serverNonce',
		'salt',
		'iterations',
		'authMessage',
		'saltedPassword'
	],
	#category : 'Kafka-Security',
	#package : 'Kafka',
	#tag : 'Security'
}

{ #category : 'instance creation' }
KafkaScramExchange class >> for: aKafkaScramAuthentication [

	^ self for: aKafkaScramAuthentication nonce: self newNonce
]

{ #category : 'instance creation' }
KafkaScramExchange class >> for: aKafkaScramAuthentication nonce: aString [

	^ self new
		  setAuthentication: aKafkaScramAuthentication nonce: aString;
		  yourself
]

{ #category : 'private' }
KafkaScramExchange class >> newNonce [
	"From the random numbers of the system where it has a file for them, as macOS and Linux do."

	| source |
	source := '/dev/urandom' asFileReference.
	source exists ifTrue: [ ^ (source binaryReadStreamDo: [ :stream | stream next: 24 ]) base64Encoded ].
	^ ((1 to: 24) collect: [ :each | (SharedRandom globalGenerator nextInteger: 256) - 1 ] as: ByteArray) base64Encoded
]

{ #category : 'private' }
KafkaScramExchange >> fieldsOf: aString [
	"As in 'r=abc,s=def'."

	^ ((aString substrings: ',') asArray
		   select: [ :each | each size > 1 and: [ each second = $= ] ]
		   thenCollect: [ :each | each first -> (each allButFirst: 2) ]) asDictionary
]

{ #category : 'messages' }
KafkaScramExchange >> finalMessageAfter: aString [
	"The proof that I know the password."

	| withoutProof clientKey signature |
	self readFirst: aString.
	withoutProof := 'c=biws,r=' , serverNonce.
	authMessage := (',' join: {
			                firstMessage.
			                aString.
			                withoutProof }) utf8Encoded.
	saltedPassword := authentication saltedPasswordWith: salt iterations: iterations.
	clientKey := authentication sign: 'Client Key' utf8Encoded with: saltedPassword.
	signature := authentication sign: authMessage with: (authentication hash: clientKey).
	^ withoutProof , ',p=' , (clientKey bitXor: signature) base64Encoded
]

{ #category : 'messages' }
KafkaScramExchange >> firstMessage [
	"The beginning says that the connection is not a part of what is signed."

	^ 'n,,' , firstMessage
]

{ #category : 'private' }
KafkaScramExchange >> readFirst: aString [

	| fields |
	fields := self fieldsOf: aString.
	fields at: $e ifPresent: [ :error | self refuse: 'says ' , error ].
	serverNonce := fields at: $r ifAbsent: [ '' ].
	(serverNonce size > nonce size and: [ serverNonce beginsWith: nonce ]) ifFalse: [ self refuse: 'did not repeat what I said' ].
	self readSalt: (fields at: $s ifAbsent: [ '' ]).
	self readIterations: (fields at: $i ifAbsent: [ '' ])
]

{ #category : 'private' }
KafkaScramExchange >> readIterations: aString [

	| limits |
	iterations := aString asInteger ifNil: [ 0 ].
	limits := authentication class iterationLimits.
	(iterations between: limits first and: limits last) ifFalse: [
			self refuse: ('wants the password to be hashed {1} times, and this client accepts {2} to {3}' format: {
						 iterations.
						 limits first.
						 limits last }) ]
]

{ #category : 'private' }
KafkaScramExchange >> readSalt: aString [

	salt := [ aString base64Decoded ]
		        on: Error
		        do: [ #[  ] ].
	salt ifEmpty: [ self refuse: 'gave no salt' ]
]

{ #category : 'private' }
KafkaScramExchange >> refuse: aString [

	KafkaError signal: 'The authentication has failed: the broker ' , aString
]

{ #category : 'initialization' }
KafkaScramExchange >> setAuthentication: aKafkaScramAuthentication nonce: aString [

	authentication := aKafkaScramAuthentication.
	nonce := aString.
	firstMessage := String streamContents: [ :stream |
			                stream
				                nextPutAll: 'n=';
				                nextPutAll: ((authentication user copyReplaceAll: '=' with: '=3D') copyReplaceAll: ',' with: '=2C');
				                nextPutAll: ',r=';
				                nextPutAll: nonce ]
]

{ #category : 'messages' }
KafkaScramExchange >> verify: aString [
	"The proof that the broker knows the password too."

	| fields signature |
	fields := self fieldsOf: aString.
	fields at: $e ifPresent: [ :error | self refuse: 'says ' , error ].
	signature := authentication sign: authMessage with: (authentication sign: 'Server Key' utf8Encoded with: saltedPassword).
	(fields at: $v ifAbsent: [ '' ]) = signature base64Encoded ifFalse: [ self refuse: 'does not know the password itself' ]
]
