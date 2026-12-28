"
I write records to three brokers, and kill one that leads a partition. The two others go on.
"
Class {
	#name : 'KafkaKilledBrokerTest',
	#superclass : 'KafkaFailureTestCase',
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'accessing' }
KafkaKilledBrokerTest class >> resources [

	^ { KafkaThreeTestBrokers }
]

{ #category : 'private' }
KafkaKilledBrokerTest >> leaders [

	^ (self administration topicNamed: topic) partitions collect: [ :each | each leader ]
]

{ #category : 'running' }
KafkaKilledBrokerTest >> tearDown [
	"Other checks need all three."

	self broker startAll.
	super tearDown
]

{ #category : 'tests' }
KafkaKilledBrokerTest >> testOneOfThreeIsKilled [

	| leaders killed |
	self sendWhile: [
			5 seconds wait.
			leaders := self leaders.
			killed := leaders first.
			self broker kill: killed.
			10 seconds wait ].
	self assert: leaders asSet size equals: 3.
	self assertCollection: self leaders asSet hasSameElements: (leaders asSet copyWithout: killed).
	self assertEachIsThereOnce
]
