"
I carry the bytes of a connection over TLS. I have the messages of KafkaSocketTransport, and signal the errors of this client.

```
transport := KafkaTLS new connectTo: 'localhost' port: 9093 within: 10 seconds.
transport send: bytes count: bytes size within: 10 seconds
```

An H2TLSTransport does the work.
"
Class {
	#name : 'KafkaTLSTransport',
	#superclass : 'Object',
	#instVars : [
		'transport'
	],
	#category : 'Kafka-TLS',
	#package : 'Kafka-TLS'
}

{ #category : 'closing' }
KafkaTLSTransport >> close [
	"Tells the broker, if the network takes it at once."

	transport closeSoon
]

{ #category : 'opening' }
KafkaTLSTransport >> handshakeWithin: aDuration [
	"A connection that TLS refuses is closed at once."

	[ self translatingErrors: [ transport handshakeWithin: aDuration asSeconds ] ] ifCurtailed: [ transport destroy ]
]

{ #category : 'testing' }
KafkaTLSTransport >> isOpen [

	^ transport isOpen
]

{ #category : 'receiving' }
KafkaTLSTransport >> receiveInto: aByteArray startingAt: anInteger [
	"Does not wait. Answers how many bytes came, up to the end of the array."

	^ self translatingErrors: [ transport receiveInto: aByteArray startingAt: anInteger ]
]

{ #category : 'sending' }
KafkaTLSTransport >> send: aByteArray count: count within: aDuration [
	"The time begins again each time that the network has taken something."

	self translatingErrors: [ transport send: aByteArray count: count within: aDuration asSeconds ]
]

{ #category : 'private' }
KafkaTLSTransport >> translatingErrors: aBlock [
	"When TLS itself refuses, the next attempt ends the same way. When the network fails, it can end better."

	^ aBlock
		  on: H2TransportError
		  do: [ :error |
		  (transport session failure ifNil: [ KafkaConnectionError ] ifNotNil: [ KafkaTLSError ]) signal: error messageText ]
]

{ #category : 'initialization' }
KafkaTLSTransport >> transport: anH2TLSTransport [

	transport := anH2TLSTransport
]

{ #category : 'receiving' }
KafkaTLSTransport >> waitForInput: milliseconds [

	transport waitForInput: milliseconds
]
