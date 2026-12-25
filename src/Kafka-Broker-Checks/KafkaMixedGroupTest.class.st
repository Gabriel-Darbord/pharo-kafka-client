"
I read a topic with one group, while its members come, leave and die. Some are in Pharo, some are the console consumer of Java, with the new protocol of groups and with the classic one.

Each record must be read. A record may come twice only as docs/consumer.md says it: when a member died that had read it, and it was one of the last that this member read in the partition.

- members: each KafkaPharoMember and KafkaJavaMember that was in the group;
- count: how many records were sent.
"
Class {
	#name : 'KafkaMixedGroupTest',
	#superclass : 'KafkaBrokerTestCase',
	#instVars : [
		'members',
		'count'
	],
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'private - checking' }
KafkaMixedGroupTest >> assertAllIsRead [

	| alive dead |
	members do: [ :each | self denyEmpty: each readings ].
	self
		assertCollection: (members flatCollect: [ :each | each readings collect: [ :reading | reading value ] ]) asSet
		hasSameElements: (1 to: count).
	alive := (members reject: [ :each | each isDead ]) flatCollect: [ :each | each readings ].
	self assert: alive asSet size equals: alive size.
	dead := members select: [ :each | each isDead ].
	dead do: [ :each | self assertOnlyTheLastOf: each areReadBy: (members copyWithout: each) ]
]

{ #category : 'private - checking' }
KafkaMixedGroupTest >> assertOnlyTheLastOf: aMember areReadBy: others [
	"In each partition: once a record was read again, all that the member read after it were too."

	| again |
	again := (others flatCollect: [ :each | each readings ]) asSet.
	(aMember readings groupedBy: [ :each | each key ]) do: [ :all |
			| twice |
			twice := all select: [ :each | again includes: each ].
			self assert: twice equals: (all last: twice size) ]
]

{ #category : 'accessing' }
KafkaMixedGroupTest >> defaultTimeLimit [

	^ 5 minutes
]

{ #category : 'private - members' }
KafkaMixedGroupTest >> javaMember: aProtocol [

	^ members add: (KafkaJavaMember new
			   startIn: self broker
			   group: topic
			   topic: topic
			   protocol: aProtocol;
			   yourself)
]

{ #category : 'accessing' }
KafkaMixedGroupTest >> numberOfPartitions [

	^ 12
]

{ #category : 'private - members' }
KafkaMixedGroupTest >> pharoMember [

	^ members add: (KafkaPharoMember new
			   start: (self consumerIn: topic);
			   yourself)
]

{ #category : 'private' }
KafkaMixedGroupTest >> sendWhile: aBlock [
	"About 500 records in a second."

	| producer sending ended |
	producer := self producer.
	ended := Semaphore new.
	sending := true.
	[
		[ sending ] whileTrue: [
				5 timesRepeat: [
						count := count + 1.
						producer send: count printString to: topic key: count printString ].
				10 milliSeconds wait ].
		ended signal ] fork.
	aBlock ensure: [ sending := false ].
	ended wait.
	producer flush
]

{ #category : 'running' }
KafkaMixedGroupTest >> setUp [

	super setUp.
	members := OrderedCollection new.
	count := 0
]

{ #category : 'tests' }
KafkaMixedGroupTest >> testMembersThatComeLeaveAndDie [

	| last classic new pharo |
	self sendWhile: [
			last := self pharoMember.
			new := self javaMember: 'consumer'.
			4 seconds wait.
			classic := self javaMember: 'classic'.
			6 seconds wait.
			new die.
			pharo := self pharoMember.
			6 seconds wait.
			pharo die.
			new := self javaMember: 'consumer'.
			6 seconds wait.
			classic die.
			pharo := self pharoMember.
			12 seconds wait.
			new leave.
			pharo leave ].
	self waitUntilAllIsRead.
	last leave.
	self assertAllIsRead
]

{ #category : 'private' }
KafkaMixedGroupTest >> waitUntilAllIsRead [

	| administration |
	administration := self administration.
	[ (administration groupNamed: topic) delay = 0 ] whileFalse: [ 500 milliSeconds wait ]
]
