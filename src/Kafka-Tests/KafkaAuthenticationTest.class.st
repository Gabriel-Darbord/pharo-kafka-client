"
I check how a connection tells the broker who the client is, with a KafkaFakeBroker.
"
Class {
	#name : 'KafkaAuthenticationTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'cluster',
		'lifetime'
	],
	#category : 'Kafka-Tests-Security',
	#package : 'Kafka-Tests',
	#tag : 'Security'
}

{ #category : 'running' }
KafkaAuthenticationTest >> setUp [
	"The broker knows PLAIN, and accepts everybody."

	super setUp.
	lifetime := 0.
	broker leadTopics: #( 'a' ) partitions: 1.
	broker
		on: KafkaSaslHandshakeRequest
		do: [ :request |
				KafkaSaslHandshakeResponse new
					errorCode: (request mechanism = 'PLAIN'
							 ifTrue: [ 0 ]
							 ifFalse: [ 33 ]);
					mechanisms: #( 'PLAIN' 'GSSAPI' );
					yourself ].
	broker
		on: KafkaSaslAuthenticateRequest
		do: [
				KafkaSaslAuthenticateResponse new
					sessionLifetimeMs: lifetime;
					yourself ].
	cluster := KafkaCluster on: broker address.
	cluster settings authentication: (KafkaPlainAuthentication user: 'ana' password: 'gruñón')
]

{ #category : 'running' }
KafkaAuthenticationTest >> tearDown [

	cluster ifNotNil: [ cluster close ].
	super tearDown
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testBrokerKnowsMeBeforeItIsAsked [

	cluster metadata.
	self assert: ((broker requests first: 4) collect: [ :each | each class ]) equals: {
			KafkaApiVersionsRequest.
			KafkaSaslHandshakeRequest.
			KafkaSaslAuthenticateRequest.
			KafkaMetadataRequest }
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testMechanismThatTheBrokerDoesNotKnow [
	"The error names those that it knows."

	cluster settings authentication: (KafkaScramAuthentication sha256User: 'ana' password: 'x').
	self
		should: [ cluster metadata ]
		raise: KafkaNotSupported
		whoseDescriptionIncludes: 'PLAIN, GSSAPI'
		description: 'The user can choose another one'
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testPasswordIsNotShown [

	self
		assert: (KafkaScramAuthentication sha256User: 'ana' password: 'secret') printString
		equals: 'a KafkaScramAuthentication for ''ana'''
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testPlain [
	"A zero, the name, a zero, the password, as RFC 4616 says."

	cluster metadata.
	self
		assert: (broker requestsOf: KafkaSaslAuthenticateRequest) first authBytes
		equals: #[ 0 ] , 'ana' utf8Encoded , #[ 0 ] , 'gruñón' utf8Encoded
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testSessionThatEnds [
	"The broker would close the connection. A new one takes the next request before that."

	| connection |
	lifetime := 200.
	cluster metadata.
	connection := cluster connectionTo: (cluster brokerNumbered: 1) role: #requests.
	self assert: connection isUsable.
	self assert: [ connection isUsable not ] becomesTrueWithin: 2 seconds.
	self assert: connection isOpen.
	self deny: (cluster connectionTo: (cluster brokerNumbered: 1) role: #requests) identicalTo: connection
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testTLSOfTheBrokerIsForgotten [
	"A listener with TLS answers with an alert of TLS."

	broker mangle: [ :bytes | #[ 21 3 3 0 2 2 10 ] ].
	self
		should: [ cluster metadata ]
		raise: KafkaNotSupported
		whoseDescriptionIncludes: 'speaks TLS'
		description: 'It says what to change'
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testTLSWithoutThePackage [
	"Each test runs with and without the package Kafka-TLS."

	(self class environment includesKey: #KafkaTLS)
		ifTrue: [ self assert: cluster settings useTLS identicalTo: cluster settings tls ]
		ifFalse: [ self should: [ cluster settings useTLS ] raise: KafkaNotSupported ]
]

{ #category : 'tests' }
KafkaAuthenticationTest >> testWrongPassword [
	"It is told at once, and not tried again."

	broker
		on: KafkaSaslAuthenticateRequest
		do: [
				KafkaSaslAuthenticateResponse new
					errorCode: 58;
					errorMessage: 'No such user';
					yourself ].
	self
		should: [ cluster metadata ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'No such user'
		description: 'What the broker says is told'.
	self assert: (broker requestsOf: KafkaSaslAuthenticateRequest) size equals: 1
]
