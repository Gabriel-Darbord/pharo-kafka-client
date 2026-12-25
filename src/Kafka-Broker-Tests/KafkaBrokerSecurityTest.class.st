"
I connect to the protected listeners of a real broker, with the right password or certificate and with a wrong one.
"
Class {
	#name : 'KafkaBrokerSecurityTest',
	#superclass : 'KafkaBrokerTestCase',
	#instVars : [
		'directory'
	],
	#category : 'Kafka-Broker-Tests-Brokers',
	#package : 'Kafka-Broker-Tests',
	#tag : 'Brokers'
}

{ #category : 'private' }
KafkaBrokerSecurityTest >> assertAccepted: aProducer [

	self assert: (aProducer send: 'hello' to: topic key: 'k') offset equals: 0
]

{ #category : 'private' }
KafkaBrokerSecurityTest >> assertRefused: aProducer because: anExceptionClass [

	self should: [ (aProducer send: 'hello' to: topic) wait ] raise: anExceptionClass
]

{ #category : 'private' }
KafkaBrokerSecurityTest >> fileNamed: aString [

	^ (directory / aString) fullName
]

{ #category : 'instance creation' }
KafkaBrokerSecurityTest >> producerAt: aListener [

	^ self closeAfterwards: (KafkaProducer on: (self broker addressOf: aListener))
]

{ #category : 'running' }
KafkaBrokerSecurityTest >> setUp [
	"OpenSSL reads the certificates from files, so they are copied out of the container."

	super setUp.
	directory := FileLocator temp asFileReference / ('kafka-' , UUID new asString36).
	directory ensureCreateDirectory.
	#( 'ca.pem' 'other.pem' 'client.pem' 'client.key' ) do: [ :each |
		directory / each binaryWriteStreamDo: [ :stream | stream nextPutAll: (self broker container contentsOfFile: '/tmp/tls/' , each) ] ]
]

{ #category : 'running' }
KafkaBrokerSecurityTest >> tearDown [

	directory ifNotNil: [ directory ensureDeleteAll ].
	super tearDown
]

{ #category : 'tests - certificates' }
KafkaBrokerSecurityTest >> testClientCertificate [

	| producer |
	producer := self producerAt: 'MUTUAL'.
	producer settings useTLS
		certificateAuthoritiesFile: (self fileNamed: 'ca.pem');
		certificateFile: (self fileNamed: 'client.pem') keyFile: (self fileNamed: 'client.key').
	self assertAccepted: producer
]

{ #category : 'tests - certificates' }
KafkaBrokerSecurityTest >> testMissingClientCertificate [

	| producer |
	producer := self producerAt: 'MUTUAL'.
	producer settings useTLS certificateAuthoritiesFile: (self fileNamed: 'ca.pem').
	self assertRefused: producer because: KafkaTLSError
]

{ #category : 'tests - passwords' }
KafkaBrokerSecurityTest >> testPlainPassword [

	| producer |
	producer := self producerAt: 'PASSWORD'.
	producer settings authentication: (KafkaPlainAuthentication user: 'ana' password: 's3=cret').
	self assertAccepted: producer
]

{ #category : 'tests - passwords' }
KafkaBrokerSecurityTest >> testScramSha256Password [

	| producer |
	producer := self producerAt: 'PASSWORD'.
	producer settings authentication: (KafkaScramAuthentication sha256User: 'ana' password: 's3=cret').
	self assertAccepted: producer
]

{ #category : 'tests - passwords' }
KafkaBrokerSecurityTest >> testScramSha512PasswordWithTLS [

	| producer |
	producer := self producerAt: 'SECRET'.
	producer settings authentication: (KafkaScramAuthentication sha512User: 'ana' password: 's3=cret').
	producer settings useTLS certificateAuthoritiesFile: (self fileNamed: 'ca.pem').
	self assertAccepted: producer
]

{ #category : 'tests - certificates' }
KafkaBrokerSecurityTest >> testTLS [

	| producer |
	producer := self producerAt: 'TLS'.
	producer settings useTLS certificateAuthoritiesFile: (self fileNamed: 'ca.pem').
	self assertAccepted: producer
]

{ #category : 'tests - certificates' }
KafkaBrokerSecurityTest >> testTLSIsMissing [
	"The broker speaks TLS, and the settings do not say so."

	self assertRefused: (self producerAt: 'TLS') because: KafkaNotSupported
]

{ #category : 'tests - certificates' }
KafkaBrokerSecurityTest >> testTLSWithAnotherAuthority [

	| producer |
	producer := self producerAt: 'TLS'.
	producer settings useTLS certificateAuthoritiesFile: (self fileNamed: 'other.pem').
	self assertRefused: producer because: KafkaTLSError
]

{ #category : 'tests - certificates' }
KafkaBrokerSecurityTest >> testTLSWithAnotherName [

	| producer |
	producer := self producerAt: 'TLS'.
	producer settings useTLS
		certificateAuthoritiesFile: (self fileNamed: 'ca.pem');
		serverName: 'example.org'.
	self assertRefused: producer because: KafkaTLSError
]

{ #category : 'tests - passwords' }
KafkaBrokerSecurityTest >> testWrongPassword [

	| producer |
	producer := self producerAt: 'PASSWORD'.
	producer settings authentication: (KafkaScramAuthentication sha256User: 'ana' password: 'wrong').
	self assertRefused: producer because: KafkaServerError
]
