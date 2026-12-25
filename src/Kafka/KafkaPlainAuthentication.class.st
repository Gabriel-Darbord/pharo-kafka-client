"
I send the user and the password as they are: SASL PLAIN, RFC 4616. Everybody on the way can read them when the connection has no TLS.

```
producer settings authentication: (KafkaPlainAuthentication user: 'ana' password: 'secret')
```
"
Class {
	#name : 'KafkaPlainAuthentication',
	#superclass : 'KafkaAuthentication',
	#category : 'Kafka-Security',
	#package : 'Kafka',
	#tag : 'Security'
}

{ #category : 'authenticating' }
KafkaPlainAuthentication >> exchangeOver: aKafkaConnection [

	| zero |
	zero := Character value: 0.
	^ (self
		   send: (String streamContents: [ :stream |
					    stream
						    nextPut: zero;
						    nextPutAll: user;
						    nextPut: zero;
						    nextPutAll: password ])
		   over: aKafkaConnection) sessionLifetimeMs
]

{ #category : 'accessing' }
KafkaPlainAuthentication >> mechanism [

	^ 'PLAIN'
]
