"
I have a broker elected that does not have the last records. The consumers have read these, and other records get their offsets. Pharo and the official client of Java must notice it at the same offset, and go on with the same record.

- java: the container with the consumers of Java, the program Truncation in checks/java;
- administration: says which brokers have the partition.
"
Class {
	#name : 'KafkaUncleanLeaderTest',
	#superclass : 'KafkaBrokerTestCase',
	#instVars : [
		'java',
		'administration'
	],
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'accessing' }
KafkaUncleanLeaderTest class >> resources [

	^ {
		  KafkaThreeTestBrokers.
		  KafkaJavaPrograms }
]

{ #category : 'private' }
KafkaUncleanLeaderTest >> consumerThatStartsAt: aSymbol [
	"It has read the first twenty records."

	| consumer |
	consumer := self consumer.
	consumer startsAt: aSymbol.
	consumer seekToBeginning.
	self assert: consumer upToEnd size equals: 20.
	^ consumer
]

{ #category : 'accessing' }
KafkaUncleanLeaderTest >> defaultTimeLimit [

	^ 10 minutes
]

{ #category : 'private - java' }
KafkaUncleanLeaderTest >> javaLines [

	^ (java run: 'cat /tmp/java.txt') output lines
]

{ #category : 'instance creation' }
KafkaUncleanLeaderTest >> newTopic [
	"One partition on two of the brokers. The third one keeps the cluster alive while one of them is gone."

	| name |
	name := 'test-' , UUID new asString36.
	self administration
		createTopic: name
		partitions: 1
		replicas: 2
		settings: {
				('min.insync.replicas' -> 1).
				('unclean.leader.election.enable' -> true) } asDictionary.
	^ name
]

{ #category : 'private' }
KafkaUncleanLeaderTest >> partition [

	^ (administration topicNamed: topic) partitions first
]

{ #category : 'private' }
KafkaUncleanLeaderTest >> send: count named: aString [
	"With a producer of its own, because a leader that lost records does not know the numbers of the one of before."

	| producer |
	producer := self producer.
	1 to: count do: [ :each | producer send: aString , each printString to: topic ].
	producer close
]

{ #category : 'running' }
KafkaUncleanLeaderTest >> setUp [

	super setUp.
	administration := self administration
]

{ #category : 'private - java' }
KafkaUncleanLeaderTest >> startJava [

	java := KafkaJavaPrograms current containerBeside: self broker.
	java run:
		('java -cp "/checks/kafkacheck.jar:/opt/kafka/libs/*" kafkacheck.Main truncation {1} {2} 20 > /tmp/java.txt 2> /tmp/java.errors &'
			 format: {
					 self broker innerAddress.
					 topic })
]

{ #category : 'running' }
KafkaUncleanLeaderTest >> tearDown [

	java ifNotNil: [ :container | container stop ].
	self broker startAll.
	super tearDown
]

{ #category : 'tests' }
KafkaUncleanLeaderTest >> testTheLogIsCut [

	| leader other strict lenient |
	leader := self partition leader.
	other := (self partition replicas copyWithout: leader) first.
	self send: 10 named: 'both-'.
	self waitUntil: [ self partition inSyncReplicas size = 2 ].
	self broker kill: other.
	self waitUntil: [ self partition inSyncReplicas asArray = { leader } ].
	self send: 10 named: 'lost-'.
	strict := self consumerThatStartsAt: #error.
	lenient := self consumerThatStartsAt: #earliest.
	self startJava.
	self waitUntil: [ self javaLines = #( 'read 20' ) ].
	self broker
		kill: leader;
		start: other.
	self waitUntil: [ self partition leader = other ].
	self send: 20 named: 'new-'.
	self
		should: [ strict nextWithin: 1 minute ]
		raise: KafkaTruncatedLog
		withExceptionDo: [ :error | self assert: error offsets associations equals: { (topic -> 0 -> 10) } ].
	self assert: (lenient nextWithin: 1 minute) valueString equals: 'new-1'.
	self waitUntil: [ self javaLines size = 3 ].
	self assert: self javaLines asArray equals: #( 'read 20' 'cut 10' 'next 10 new-1' )
]

{ #category : 'private' }
KafkaUncleanLeaderTest >> waitUntil: aBlock [

	| end |
	end := DateAndTime now + 2 minutes.
	[ aBlock value ] whileFalse: [
			self assert: DateAndTime now < end description: 'It takes too long'.
			200 milliSeconds wait ]
]
