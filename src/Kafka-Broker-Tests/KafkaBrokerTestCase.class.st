"
I give each test a new topic with four partitions on a KafkaTestBroker, and close the clients that it made with me.
"
Class {
	#name : 'KafkaBrokerTestCase',
	#superclass : 'TestCase',
	#instVars : [
		'clients',
		'topic'
	],
	#category : 'Kafka-Broker-Tests-Brokers',
	#package : 'Kafka-Broker-Tests',
	#tag : 'Brokers'
}

{ #category : 'testing' }
KafkaBrokerTestCase class >> isAbstract [

	^ self == KafkaBrokerTestCase
]

{ #category : 'accessing' }
KafkaBrokerTestCase class >> resources [

	^ { KafkaTestBroker }
]

{ #category : 'instance creation' }
KafkaBrokerTestCase >> administration [

	^ self closeAfterwards: (KafkaAdministration on: self broker address)
]

{ #category : 'accessing' }
KafkaBrokerTestCase >> broker [

	^ KafkaTestBroker current
]

{ #category : 'private' }
KafkaBrokerTestCase >> closeAfterwards: aClient [

	^ clients add: aClient
]

{ #category : 'instance creation' }
KafkaBrokerTestCase >> consumer [
	"Of all the partitions, without a group."

	^ self closeAfterwards: (KafkaConsumer on: self broker address topics: { topic })
]

{ #category : 'instance creation' }
KafkaBrokerTestCase >> consumerIn: aGroup [

	^ self closeAfterwards: (KafkaConsumer on: self broker address group: aGroup topics: { topic })
]

{ #category : 'accessing' }
KafkaBrokerTestCase >> defaultTimeLimit [

	^ 1 minute
]

{ #category : 'instance creation' }
KafkaBrokerTestCase >> newTopic [

	| name |
	name := 'test-' , UUID new asString36.
	self administration createTopic: name partitions: 4.
	^ name
]

{ #category : 'instance creation' }
KafkaBrokerTestCase >> producer [

	^ self closeAfterwards: (KafkaProducer on: self broker address)
]

{ #category : 'running' }
KafkaBrokerTestCase >> setUp [

	super setUp.
	clients := OrderedCollection new.
	topic := self newTopic
]

{ #category : 'running' }
KafkaBrokerTestCase >> tearDown [
	"The last one first: a consumer then leaves its group before the producer that it reads from."

	clients ifNotNil: [
			clients reverseDo: [ :each |
					[ each close ]
						on: KafkaError
						do: [ "The test has looked at the errors that it expects." ] ] ].
	super tearDown
]
