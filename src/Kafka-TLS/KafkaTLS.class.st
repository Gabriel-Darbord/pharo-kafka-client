"
I open the connections of a client with TLS, and say which brokers it accepts and which certificate it shows them.

```
producer := KafkaProducer on: 'localhost:9093'.
producer settings useTLS
	certificateAuthoritiesFile: 'ca.pem';
	certificateFile: 'client.pem' keyFile: 'client.key'
```

As I am created, I accept a broker whose certificate comes from an authority that the system trusts, is valid today, and names the host that the client connects to. #certificateAuthoritiesFile: replaces the authorities of the system by those of a file. #serverName: gives the name to expect when the brokers are reached by another one.

#acceptAnyServerCertificate turns the check off. Then anybody on the way can read and change what is sent.

All files are PEM. TLS itself is done by OpenSSL, through the package HTTP2-TLS.
"
Class {
	#name : 'KafkaTLS',
	#superclass : 'H2ClientTLSSettings',
	#category : 'Kafka-TLS',
	#package : 'Kafka-TLS'
}

{ #category : 'connecting' }
KafkaTLS >> connectTo: hostName port: port within: aDuration [
	"Answers a KafkaTLSTransport that is ready to send. The session comes first: a wrong file is known before anything is connected."

	| session |
	session := self newSessionFor: hostName.
	^ [
		  KafkaTLSTransport new
			  transport: (H2TLSTransport on: (self openSocketTo: hostName port: port within: aDuration) session: session);
			  handshakeWithin: aDuration;
			  yourself ] ifCurtailed: [ session free ]
]

{ #category : 'private' }
KafkaTLS >> newSessionFor: hostName [

	^ [ KafkaTLSSession context: self context serverName: (self serverNameFor: hostName) protocol: nil ]
		  on: H2TransportError
		  do: [ :error | KafkaTLSError signal: error messageText ]
]

{ #category : 'private' }
KafkaTLS >> openSocketTo: hostName port: port within: aDuration [

	^ [ H2SocketTransport connectTo: hostName port: port within: aDuration asSeconds ]
		  on: H2TransportError
		  do: [ :error | KafkaConnectionError signal: error messageText ]
]
