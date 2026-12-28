"
I share the partitions in groups with lasting members, and in groups that read topics by a pattern. Each check runs with three console consumers of Java, and then with members in Pharo beside one of Java. The cluster says who has which partitions, and both groups must share them alike. Each record must be read once.

- members: each KafkaPharoMember and KafkaJavaMember that was in the group;
- administration: says who has which partitions;
- count: how many records were sent.
"
Class {
	#name : 'KafkaSharedGroupTest',
	#superclass : 'KafkaBrokerTestCase',
	#instVars : [
		'members',
		'administration',
		'count'
	],
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'private' }
KafkaSharedGroupTest >> assertAllIsReadOnce [

	self waitUntilAllIsCommitted.
	members do: [ :each | each isDead ifFalse: [ each leave ] ].
	self
		assert: (members flatCollect: [ :each | each readings collect: [ :reading | reading value ] ]) sorted asArray
		equals: (1 to: count) asArray
]

{ #category : 'private - checking' }
KafkaSharedGroupTest >> checkLastingMembers: kinds [
	"Each of them leaves and comes back. The others never lose a partition, and it gets its own ones again."

	| names running readers shares |
	names := #( 'a' 'b' 'c' ).
	running := Dictionary new.
	names with: kinds do: [ :name :kind | running at: name put: (self start: kind named: name) ].
	readers := self waitUntilThreeHave: 4.
	shares := self sharesOf: readers.
	self send: 500 to: topic.
	self waitUntilAllIsCommitted.
	names with: kinds do: [ :name :kind |
			| before |
			before := (readers detect: [ :each | each instanceId = name ]) id.
			(running at: name) leave.
			self send: 500 to: topic.
			self
				assert: (self sharesOf: self readers) associations asSet \ { (name -> (shares at: name)) }
				equals: shares associations asSet \ { (name -> (shares at: name)) }.
			running at: name put: (self start: kind named: name).
			self waitUntil: [
					readers := self readers.
					readers anySatisfy: [ :each | each instanceId = name and: [ each id ~= before and: [ each partitions isNotEmpty ] ] ] ].
			self assert: (self sharesOf: readers) equals: shares ].
	self assertAllIsReadOnce
]

{ #category : 'private - checking' }
KafkaSharedGroupTest >> checkPattern: kinds [
	"A topic that is there before the group, one that comes later, and one that does not match."

	| readers |
	administration createTopic: topic , '-news-1' partitions: 6.
	self send: 300 to: topic , '-news-1'.
	kinds do: [ :each | self start: each matching: topic , '-news-.*' ].
	self waitUntilThreeHave: 2.
	administration createTopic: topic , '-news-2' partitions: 6.
	self send: 300 to: topic , '-news-2'.
	readers := self waitUntilThreeHave: 4.
	self assert: (readers flatCollect: [ :each | each partitions collect: [ :partition | partition key ] ]) asSet size equals: 2.
	self assertAllIsReadOnce
]

{ #category : 'accessing' }
KafkaSharedGroupTest >> defaultTimeLimit [

	^ 5 minutes
]

{ #category : 'accessing' }
KafkaSharedGroupTest >> numberOfPartitions [

	^ 12
]

{ #category : 'private' }
KafkaSharedGroupTest >> readers [
	"Empty while the group is not there yet."

	^ [ (administration groupNamed: topic) members ]
		  on: KafkaServerError
		  do: [ :error |
				  error code = 69 ifFalse: [ error pass ].
				  #(  ) ]
]

{ #category : 'private' }
KafkaSharedGroupTest >> send: anInteger to: aTopic [

	| producer |
	producer := self producer.
	anInteger timesRepeat: [
			count := count + 1.
			producer send: count printString to: aTopic key: count printString ].
	producer close
]

{ #category : 'running' }
KafkaSharedGroupTest >> setUp [

	super setUp.
	administration := self administration.
	members := OrderedCollection new.
	count := 0
]

{ #category : 'private' }
KafkaSharedGroupTest >> sharesOf: someReaders [
	"From the name of a lasting member to its partitions."

	^ someReaders
		  collect: [ :each | each instanceId -> (each partitions sorted: [ :one :other | one value < other value ]) asArray ]
		  as: Dictionary
]

{ #category : 'private - members' }
KafkaSharedGroupTest >> start: aKind matching: aPattern [
	"Java compares the pattern itself, so it has to look often for new topics. For Pharo the broker does it."

	^ members add: (aKind = #java
			   ifTrue: [
					   KafkaJavaMember new
						   startIn: self broker
						   group: topic
						   topics: '--include "' , aPattern , '"'
						   settings: #( 'group.protocol=consumer' 'metadata.max.age.ms=1000' );
						   yourself ]
			   ifFalse: [
					   KafkaPharoMember new
						   start: (self closeAfterwards: (KafkaConsumer on: self broker address group: topic topicsMatching: aPattern));
						   yourself ])
]

{ #category : 'private - members' }
KafkaSharedGroupTest >> start: aKind named: aName [

	^ members add: (aKind = #java
			   ifTrue: [
					   KafkaJavaMember new
						   startIn: self broker
						   group: topic
						   topics: '--topic ' , topic
						   settings: {
								   'group.protocol=consumer'.
								   ('group.instance.id=' , aName) };
						   yourself ]
			   ifFalse: [
					   KafkaPharoMember new
						   start: ((self consumerIn: topic)
								    groupInstanceId: aName;
								    yourself);
						   yourself ])
]

{ #category : 'tests' }
KafkaSharedGroupTest >> testLastingMemberThatIsKilled [
	"The coordinator does not know yet that it is gone, and refuses the next one with its name. That one waits."

	| killed |
	killed := self start: #pharo named: 'a'.
	self send: 100 to: topic.
	self waitUntilAllIsCommitted.
	killed die.
	self send: 100 to: topic.
	self start: #pharo named: 'a'.
	self assertAllIsReadOnce
]

{ #category : 'tests' }
KafkaSharedGroupTest >> testLastingMembersOfJava [

	self checkLastingMembers: #( java java java )
]

{ #category : 'tests' }
KafkaSharedGroupTest >> testLastingMembersOfPharoAndJava [

	self checkLastingMembers: #( pharo java pharo )
]

{ #category : 'tests' }
KafkaSharedGroupTest >> testPatternOfJava [

	self checkPattern: #( java java java )
]

{ #category : 'tests' }
KafkaSharedGroupTest >> testPatternOfPharoAndJava [

	self checkPattern: #( pharo java pharo )
]

{ #category : 'private' }
KafkaSharedGroupTest >> waitUntil: aBlock [

	| end |
	end := DateAndTime now + 1 minute.
	[ aBlock value ] whileFalse: [
			self assert: DateAndTime now < end description: 'It takes too long'.
			200 milliSeconds wait ]
]

{ #category : 'private' }
KafkaSharedGroupTest >> waitUntilAllIsCommitted [

	self waitUntil: [ ((administration groupNamed: topic) places sumNumbers: [ :each | each offset ifNil: [ 0 ] ]) = count ]
]

{ #category : 'private' }
KafkaSharedGroupTest >> waitUntilThreeHave: anInteger [
	"So many partitions each. The broker can need several steps for that. Answers the readers."

	| readers |
	self waitUntil: [
			readers := self readers.
			(readers collect: [ :each | each partitions size ]) asArray = {
				anInteger.
				anInteger.
				anInteger } ].
	^ readers
]
