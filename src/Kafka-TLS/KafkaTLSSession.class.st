"
I am TLS on one connection to a broker. A web client offers the protocols that it speaks while TLS begins. A broker expects nothing of the kind, so I offer nothing.

```
session := KafkaTLSSession context: KafkaTLS new context serverName: 'localhost' protocol: nil.
session handshake ""false: I need an answer of the broker first""
```
"
Class {
	#name : 'KafkaTLSSession',
	#superclass : 'H2ClientTLSSession',
	#category : 'Kafka-TLS',
	#package : 'Kafka-TLS'
}

{ #category : 'private' }
KafkaTLSSession >> acceptsProtocol: aStringOrNil [

	^ true
]

{ #category : 'accessing' }
KafkaTLSSession >> failure [
	"What TLS refused, nil when only the network failed."

	^ failure
]

{ #category : 'private' }
KafkaTLSSession >> prepareSide [
	"Without the offer of my superclass."

	^ self setServerName
]
