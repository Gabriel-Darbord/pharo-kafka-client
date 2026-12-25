"
I check what happens to a producer and a consumer when Pharo quits, and when an image is started that was saved while they worked. I call KafkaOpenClients as Pharo does, and never quit.

- broker, log: where the producer writes;
- source, topics, group: another broker, where the consumer reads.
"
Class {
	#name : 'KafkaOpenClientsTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'log',
		'source',
		'topics',
		'group',
		'producer',
		'consumer'
	],
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'private' }
KafkaOpenClientsTest >> leaves [
	"How often the consumer said that it leaves its group."

	^ (source requestsOf: KafkaConsumerGroupHeartbeatRequest) count: [ :each | each memberEpoch < 0 ]
]

{ #category : 'running' }
KafkaOpenClientsTest >> setUp [

	super setUp.
	log := KafkaFakeLog on: broker topics: #( 'fruits' ) partitions: 1.
	producer := KafkaProducer on: broker address.
	source := KafkaFakeBroker new.
	source start.
	topics := KafkaFakeTopics on: source topics: #( 'nuts' ) partitions: 1.
	group := KafkaFakeGroup on: source topics: #( 'nuts' ).
	group assign: { ('nuts' -> 0) }.
	consumer := KafkaConsumer on: source address group: 'readers' topics: #( 'nuts' ).
	consumer maximumWait: 20 milliSeconds
]

{ #category : 'running' }
KafkaOpenClientsTest >> tearDown [

	[ producer close ]
		on: KafkaError
		do: [ "The test has looked at it" ].
	consumer close.
	source stop.
	super tearDown
]

{ #category : 'tests' }
KafkaOpenClientsTest >> testClientsAreKnownWhileTheyWork [

	self denyCollection: KafkaOpenClients clients includesAny: {
			producer.
			consumer }.
	producer send: 'pear' to: 'fruits'.
	consumer nextWithin: 0 seconds.
	self assertCollection: KafkaOpenClients clients includesAll: {
			producer.
			consumer }.
	producer close.
	consumer close.
	self denyCollection: KafkaOpenClients clients includesAny: {
			producer.
			consumer }
]

{ #category : 'tests' }
KafkaOpenClientsTest >> testQuit [
	"A record that waits is sent, and one that was read is committed."

	topics add: #( 'nut' ) to: 'nuts' at: 0.
	consumer nextWithin: 3 seconds.
	producer linger: 1 hour.
	producer send: 'pear' to: 'fruits'.
	KafkaOpenClients
		close: {
				producer.
				consumer }
		within: 5 seconds.
	self assert: (log valuesOf: 'fruits' at: 0) equals: #( 'pear' ).
	self assert: (group offsetAt: 'nuts' -> 0) equals: 1.
	self assert: self leaves equals: 1.
	self assert: producer isClosed.
	self assert: consumer isClosed
]

{ #category : 'tests' }
KafkaOpenClientsTest >> testQuitDoesNotWaitForever [
	"The broker does not answer."

	| delivery time |
	broker
		on: KafkaProduceRequest
		do: [ nil ].
	delivery := producer send: 'pear' to: 'fruits'.
	time := [ KafkaOpenClients close: { producer } within: 200 milliSeconds ] timeToRun.
	self assert: time < 3 seconds.
	self assert: producer isClosed.
	self should: [ delivery wait ] raise: KafkaClosed
]

{ #category : 'tests' }
KafkaOpenClientsTest >> testQuitWhileABlockSends [
	"The block may finish: its producer is closed after the consumer."

	| process |
	topics add: #( 'nut' ) to: 'nuts' at: 0.
	process := [
		           consumer do: [ :record |
				           50 milliSeconds wait.
				           (producer send: record value to: 'fruits') wait ] ] fork.
	self assert: [ consumer partitions isNotEmpty and: [ consumer partitions first position isNotNil ] ] becomesTrueWithin: 3 seconds.
	KafkaOpenClients
		close: {
				producer.
				consumer }
		within: 5 seconds.
	self assert: [ process isTerminated ] becomesTrueWithin: 1 second.
	self assert: (log valuesOf: 'fruits' at: 0) size equals: ((group offsetAt: 'nuts' -> 0) ifNil: [ 0 ])
]

{ #category : 'tests' }
KafkaOpenClientsTest >> testSavedImageGoesOn [

	producer send: 'pear' to: 'fruits'.
	KafkaOpenClients
		shutDown: false;
		startUp: false.
	self deny: producer isClosed.
	(producer send: 'apple' to: 'fruits') wait.
	self assert: (log valuesOf: 'fruits' at: 0) equals: #( 'pear' 'apple' )
]

{ #category : 'tests' }
KafkaOpenClientsTest >> testStartedAgain [
	"Nothing goes out: the image that was saved can have sent it already."

	| delivery process |
	topics add: #( 'nut' ) to: 'nuts' at: 0.
	process := [ consumer do: [ :record | record value ] ] fork.
	self assert: [ group members isNotEmpty ] becomesTrueWithin: 3 seconds.
	producer linger: 1 hour.
	delivery := producer send: 'pear' to: 'fruits'.
	producer abandon.
	consumer abandon.
	self
		should: [ delivery wait ]
		raise: KafkaClosed
		whoseDescriptionIncludes: 'started again'
		description: 'It says why'.
	self should: [ producer send: 'apple' to: 'fruits' ] raise: KafkaClosed.
	self assert: [ process isTerminated ] becomesTrueWithin: 2 seconds.
	self assertEmpty: (log valuesOf: 'fruits' at: 0).
	self assertEmpty: group commits.
	self assert: self leaves equals: 0
]
