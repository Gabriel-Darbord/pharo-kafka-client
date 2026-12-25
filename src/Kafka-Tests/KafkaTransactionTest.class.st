"
I check the transactions of a producer against a broker in the image.

- ends: whether each transaction that ended was committed.
"
Class {
	#name : 'KafkaTransactionTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'log',
		'producer',
		'epoch',
		'ends'
	],
	#category : 'Kafka-Tests-Producer',
	#package : 'Kafka-Tests',
	#tag : 'Producer'
}

{ #category : 'helpers' }
KafkaTransactionTest >> end: aRequest [

	ends add: aRequest committed.
	epoch := epoch + 1.
	^ KafkaEndTxnResponse new
		  producerId: aRequest producerId;
		  producerEpoch: epoch;
		  yourself
]

{ #category : 'helpers' }
KafkaTransactionTest >> refuseEndWith: aCode times: anInteger [

	| count |
	count := 0.
	broker
		on: KafkaEndTxnRequest
		do: [ :request |
				(count := count + 1) > anInteger
					ifTrue: [ self end: request ]
					ifFalse: [
							KafkaEndTxnResponse new
								errorCode: aCode;
								yourself ] ]
]

{ #category : 'running' }
KafkaTransactionTest >> setUp [

	super setUp.
	log := KafkaFakeLog on: broker topics: #( 'fruits' ) partitions: 1.
	ends := OrderedCollection new.
	epoch := 0.
	broker
		beCoordinator;
		feature: 'transaction.version' level: 2;
		on: KafkaEndTxnRequest
		do: [ :request | self end: request ].
	producer := KafkaProducer on: broker address.
	producer
		transactionalId: 'shop';
		deliveryTimeout: 5 seconds.
	producer settings
		firstRetryDelay: 5 milliSeconds;
		retryTimeout: 2 seconds
]

{ #category : 'running' }
KafkaTransactionTest >> tearDown [

	[ producer close ]
		on: KafkaError
		do: [ "The test has looked at it" ].
	super tearDown
]

{ #category : 'tests' }
KafkaTransactionTest >> testAnotherProducerTookTheName [
	"PRODUCER_FENCED. This one can not go on."

	self refuseEndWith: 90 times: 1.
	self
		should: [ producer inTransaction: [ producer send: 'pear' to: 'fruits' ] ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'PRODUCER_FENCED'
		description: 'The commit tells it'.
	self
		should: [ producer inTransaction: [ producer send: 'pear' to: 'fruits' ] ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'PRODUCER_FENCED'
		description: 'And it stays so'
]

{ #category : 'tests' }
KafkaTransactionTest >> testAnswerThatGetsLost [

	| count |
	count := 0.
	log loseAnswer: [ (count := count + 1) = 1 ].
	producer inTransaction: [ producer send: 'pear' to: 'fruits' ].
	self assert: ends asArray equals: #( true ).
	self assert: (log valuesOf: 'fruits' at: 0) equals: #( 'pear' )
]

{ #category : 'tests' }
KafkaTransactionTest >> testCommit [

	| requests |
	self
		assert: (producer inTransaction: [
					 producer send: 'pear' to: 'fruits'.
					 producer send: 'apple' to: 'fruits'.
					 42 ])
		equals: 42.
	producer inTransaction: [ producer send: 'plum' to: 'fruits' ].
	self assert: ends asArray equals: #( true true ).
	self assert: (log valuesOf: 'fruits' at: 0) equals: #( 'pear' 'apple' 'plum' ).
	requests := broker requestsOf: KafkaProduceRequest.
	self assert: (requests collect: [ :each | each transactionalId ] as: Set) asArray equals: #( 'shop' ).
	self
		assert: (requests collect: [ :each |
					 | batch |
					 batch := (KafkaRecordBatch allIn: each topicData first partitionData first records) first.
					 {
						 batch isTransactional.
						 batch producerEpoch.
						 batch baseSequence } ])
		equals: {
				{ true. 0. 0 }.
				{ true. 1. 0 } }
]

{ #category : 'tests' }
KafkaTransactionTest >> testEmptyTransaction [
	"There is nothing to tell the broker."

	producer inTransaction: [ ].
	self assertEmpty: ends
]

{ #category : 'tests' }
KafkaTransactionTest >> testEndIsTriedAgain [
	"CONCURRENT_TRANSACTIONS: the broker still works on it."

	self refuseEndWith: 51 times: 2.
	producer inTransaction: [ producer send: 'pear' to: 'fruits' ].
	self assert: ends asArray equals: #( true )
]

{ #category : 'tests' }
KafkaTransactionTest >> testErrorAborts [

	| never |
	self
		should: [
				producer inTransaction: [
						(producer send: 'pear' to: 'fruits') wait.
						producer linger: 1 hour.
						never := producer send: 'apple' to: 'fruits'.
						1 / 0 ] ]
		raise: ZeroDivide.
	self assert: ends asArray equals: #( false ).
	self assert: never error class equals: KafkaAborted.
	producer linger: 0 seconds.
	producer inTransaction: [ producer send: 'plum' to: 'fruits' ].
	self assert: ends asArray equals: #( false true )
]

{ #category : 'tests' }
KafkaTransactionTest >> testLostRecordAborts [
	"Nobody asked the delivery, and still the transaction is not committed."

	log refuse: [ 10 ].
	self should: [ producer inTransaction: [ producer send: 'pear' to: 'fruits' ] ] raise: KafkaServerError.
	self assert: ends asArray equals: #( false )
]

{ #category : 'tests' }
KafkaTransactionTest >> testLostRecordThatTheBlockCatchesAborts [
	"The block has seen the error, and still the other records can not be read alone."

	log refuse: [ :batch | (batch records anySatisfy: [ :each | each valueString = 'pear' ]) ifTrue: [ 10 ] ].
	self
		should: [
				producer inTransaction: [
						producer send: 'apple' to: 'fruits'.
						producer flush.
						producer send: 'pear' to: 'fruits'.
						[ producer flush ]
							on: KafkaError
							do: [ "The block goes on" ] ] ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'MESSAGE_TOO_LARGE'
		description: 'The error of the record'.
	self assert: ends asArray equals: #( false ).
	producer inTransaction: [ producer send: 'plum' to: 'fruits' ].
	self assert: ends asArray equals: #( false true )
]

{ #category : 'tests' }
KafkaTransactionTest >> testOldCluster [

	broker feature: 'transaction.version' level: 1.
	self should: [ producer inTransaction: [ ] ] raise: KafkaNotSupported
]

{ #category : 'tests' }
KafkaTransactionTest >> testOutsideOfATransaction [

	self should: [ producer send: 'pear' to: 'fruits' ] raise: KafkaError
]

{ #category : 'tests' }
KafkaTransactionTest >> testRefusedRecordThatTheBlockCatchesAborts [
	"This one is refused before it is sent."

	self
		should: [
				producer inTransaction: [
						producer send: 'apple' to: 'fruits'.
						[ producer send: 'pear' to: 'vegetables' ]
							on: KafkaError
							do: [ "The block goes on" ] ] ]
		raise: KafkaError.
	self assert: ends asArray equals: #( false )
]

{ #category : 'tests' }
KafkaTransactionTest >> testTransactionInATransaction [

	self should: [ producer inTransaction: [ producer inTransaction: [ ] ] ] raise: KafkaError
]

{ #category : 'tests' }
KafkaTransactionTest >> testWithoutName [

	producer transactionalId: nil.
	self should: [ producer inTransaction: [ ] ] raise: KafkaError
]
