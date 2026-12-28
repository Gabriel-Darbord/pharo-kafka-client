"
I pause the leader of a partition, so that another broker is elected, and records are read and written there. Then the old leader goes on, and the two others are paused, so it cannot hear of the election. It knows nothing about the leader that wrote the last record that was read. But no log was cut: a consumer that asks it must wait, and go on at its place when the others are back.

- paused: the numbers of the brokers that I paused.
"
Class {
	#name : 'KafkaPausedBrokerTest',
	#superclass : 'KafkaBrokerTestCase',
	#instVars : [
		'paused'
	],
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'accessing' }
KafkaPausedBrokerTest class >> resources [

	^ { KafkaThreeTestBrokers }
]

{ #category : 'private' }
KafkaPausedBrokerTest >> consumerAt: aBroker [
	"It knows only this broker at first."

	^ self closeAfterwards: (KafkaConsumer on: (self broker addressOfBroker: aBroker) topics: { topic })
]

{ #category : 'accessing' }
KafkaPausedBrokerTest >> defaultTimeLimit [

	^ 5 minutes
]

{ #category : 'private' }
KafkaPausedBrokerTest >> leaderSeenBy: aBroker [

	| administration |
	administration := self closeAfterwards: (KafkaAdministration on: (self broker addressOfBroker: aBroker)).
	^ (administration topicNamed: topic) partitions first leader
]

{ #category : 'accessing' }
KafkaPausedBrokerTest >> numberOfPartitions [

	^ 1
]

{ #category : 'private' }
KafkaPausedBrokerTest >> pause: aBroker [

	self broker pause: aBroker.
	paused add: aBroker
]

{ #category : 'private' }
KafkaPausedBrokerTest >> read: count with: aConsumer [

	^ (1 to: count) collect: [ :each | (aConsumer nextWithin: 1 minute) valueString ]
]

{ #category : 'private' }
KafkaPausedBrokerTest >> resumeAll [

	paused do: [ :each | self broker resume: each ].
	paused := Set new
]

{ #category : 'private' }
KafkaPausedBrokerTest >> send: aCollection through: aBroker [

	| producer |
	producer := self closeAfterwards: (KafkaProducer on: (self broker addressOfBroker: aBroker)).
	aCollection do: [ :each | producer send: each to: topic ].
	producer close
]

{ #category : 'running' }
KafkaPausedBrokerTest >> setUp [

	paused := Set new.
	super setUp
]

{ #category : 'running' }
KafkaPausedBrokerTest >> tearDown [

	self resumeAll.
	super tearDown
]

{ #category : 'tests' }
KafkaPausedBrokerTest >> testOldLeaderDoesNotKnowTheNewOne [

	| old others reader place |
	old := self leaderSeenBy: 1.
	others := #( 1 2 3 ) copyWithout: old.
	self send: #( 'one' 'two' ) through: old.
	self pause: old.
	self waitUntil: [ (self leaderSeenBy: others first) ~= old ].
	self send: #( 'three' ) through: others first.
	reader := self consumerAt: others first.
	self assert: (reader upToEnd collect: [ :each | each valueString ]) equals: #( 'one' 'two' 'three' ).
	place := reader partitions first in: [ :each | each position -> each leaderEpoch ].
	self send: #( 'four' ) through: others first.

	others do: [ :each | self pause: each ].
	self broker resume: old.
	reader := self consumerAt: old.
	reader goBackTo: { (reader partitions first -> place) }.
	self assert: (reader nextWithin: 5 seconds) isNil.
	self resumeAll.
	self assert: (reader nextWithin: 1 minute) valueString equals: 'four'
]
