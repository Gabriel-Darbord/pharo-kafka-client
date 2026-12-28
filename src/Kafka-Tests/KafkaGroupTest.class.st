"
I test a consumer in a group, against KafkaFakeTopics and KafkaFakeGroup.
"
Class {
	#name : 'KafkaGroupTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'topics',
		'group',
		'consumer'
	],
	#category : 'Kafka-Tests-Consumer',
	#package : 'Kafka-Tests',
	#tag : 'Consumer'
}

{ #category : 'helping' }
KafkaGroupTest >> checkDeletedTopic: aBlock [
	"A record of each topic is read, and none is committed when one of the topics is deleted. The block runs between that and the news for the consumer."

	| time |
	group assign: {
			('fruits' -> 0).
			('nuts' -> 1) }.
	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'walnut' ) to: 'nuts' at: 1.
	consumer commitInterval: 1 hour.
	self assert: (self read: 2) sorted equals: #( 'pear' 'walnut' ).
	topics delete: 'nuts'.
	aBlock value.
	group delete: 'nuts'.
	topics add: #( 'apple' ) to: 'fruits' at: 0.
	time := [ self assert: (self read: 1) equals: #( 'apple' ) ] timeToRun.
	self
		assert: [
				consumer nextWithin: 0 seconds.
				consumer partitions size = 1 ]
		becomesTrueWithin: 1 second.
	self assert: (group offsetAt: 'fruits' -> 0) >= 1.
	self assert: (group offsetAt: 'nuts' -> 1) isNil.
	self assert: time < 1 second
]

{ #category : 'helping' }
KafkaGroupTest >> heartbeats [

	^ broker requestsOf: KafkaConsumerGroupHeartbeatRequest
]

{ #category : 'helping' }
KafkaGroupTest >> newConsumer [

	^ self prepare: (KafkaConsumer on: broker address group: 'readers' topics: #( 'fruits' 'nuts' ))
]

{ #category : 'helping' }
KafkaGroupTest >> newConsumerMatching: aPattern [

	^ self prepare: (KafkaConsumer on: broker address group: 'readers' topicsMatching: aPattern)
]

{ #category : 'helping' }
KafkaGroupTest >> prepare: aConsumer [

	aConsumer maximumWait: 20 milliSeconds.
	aConsumer settings
		firstRetryDelay: 5 milliSeconds;
		retryTimeout: 2 seconds.
	^ aConsumer
]

{ #category : 'helping' }
KafkaGroupTest >> read: count [
	"The values of so many records."

	^ (1 to: count) collect: [ :each | (consumer nextWithin: 3 seconds) valueString ] as: Array
]

{ #category : 'running' }
KafkaGroupTest >> setUp [

	super setUp.
	topics := KafkaFakeTopics on: broker topics: #( 'fruits' 'nuts' ) partitions: 2.
	group := KafkaFakeGroup on: broker topics: #( 'fruits' 'nuts' ).
	group assign: { ('fruits' -> 0) }.
	consumer := self newConsumer
]

{ #category : 'running' }
KafkaGroupTest >> tearDown [

	consumer close.
	super tearDown
]

{ #category : 'tests - lasting members' }
KafkaGroupTest >> testAnotherTookTheNameOfALastingMember [

	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer groupInstanceId: 'shelf-1'.
	self read: 1.
	group refuseHeartbeats: [ 82 ].
	self
		should: [ consumer nextWithin: 3 seconds ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'FENCED_INSTANCE_ID'
		description: 'It says why'
]

{ #category : 'tests' }
KafkaGroupTest >> testCloseForGoodWithoutAGroup [

	| alone |
	alone := KafkaConsumer on: 'localhost:1' topics: #( 'a' ).
	alone closeForGood.
	self assert: alone isClosed
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testCommit [

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	consumer commitsAlone: false.
	self read: 1.
	consumer commit.
	self assert: (group offsetAt: 'fruits' -> 0) equals: 1.
	consumer commit.
	self assert: group commits size equals: 1.
	self read: 1.
	consumer close.
	self assert: (group offsetAt: 'fruits' -> 0) equals: 1
]

{ #category : 'tests - members' }
KafkaGroupTest >> testCommitAfterItWasPutOut [
	"Another member may have read on, so the commit is refused here too."

	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer commitsAlone: false.
	self read: 1.
	group forget.
	self
		assert: [ (broker requestsOf: KafkaConsumerGroupHeartbeatRequest) last memberEpoch = 0 or: [ group members isNotEmpty ] ]
		becomesTrueWithin: 3 seconds.
	self
		should: [ consumer commit ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'UNKNOWN_MEMBER_ID'
		description: 'It says so'.
	self assertEmpty: group commits
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testCommitInATransaction [

	| request producer ends codes |
	ends := OrderedCollection new.
	codes := #( 113 51 0 ) asOrderedCollection.
	broker
		feature: 'transaction.version' level: 2;
		on: KafkaInitProducerIdRequest
		do: [
				KafkaInitProducerIdResponse new
					producerId: 7;
					producerEpoch: 3;
					yourself ];
		on: KafkaEndTxnRequest
		do: [ :each |
				ends add: each committed.
				KafkaEndTxnResponse new
					producerId: 7;
					producerEpoch: 4;
					yourself ];
		on: KafkaTxnOffsetCommitRequest
		do: [ :each |
				request := each.
				KafkaTxnOffsetCommitResponse new
					topics: { (KafkaTxnOffsetCommitResponseTopic new
							 topicId: (broker idOf: 'fruits');
							 partitions: { (KafkaTxnOffsetCommitResponsePartition new
									  partitionIndex: 0;
									  errorCode: codes removeFirst;
									  yourself) };
							 yourself) };
					yourself ].
	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	producer := KafkaProducer on: broker address.
	producer transactionalId: 'shop'.
	producer settings firstRetryDelay: 5 milliSeconds.
	[
		self read: 2.
		self
			should: [ producer inTransaction: [ producer commitOffsetsOf: consumer ] ]
			raise: KafkaError
			whoseDescriptionIncludes: 'commitsAlone'
			description: 'It can not do both'.
		consumer commitsAlone: false.
		self should: [ producer commitOffsetsOf: consumer ] raise: KafkaError.
		producer inTransaction: [ producer commitOffsetsOf: consumer ].
		self assert: ends asArray equals: #( true ).
		self assert: request groupId equals: 'readers'.
		self assert: request transactionalId equals: 'shop'.
		self assert: request producerId equals: 7.
		self assert: request producerEpoch equals: 3.
		self assert: request memberId equals: group members first.
		self assert: request generationIdOrMemberEpoch equals: 1.
		self assert: request topics first partitions first committedOffset equals: 2 ] ensure: [ producer close ]
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testCommitInTheBlock [
	"The record that the block has now is a part of it."

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	consumer commitsAlone: false.
	consumer do: [ :each |
			consumer commit.
			self assert: (group offsetAt: 'fruits' -> 0) equals: each offset + 1.
			each offset = 1 ifTrue: [ consumer stop ] ]
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testCommitIsRefused [
	"GROUP_AUTHORIZATION_FAILED does not go away."

	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer commitsAlone: false.
	self read: 1.
	group refuseCommits: [ 30 ].
	self
		should: [ consumer commit ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'GROUP_AUTHORIZATION_FAILED'
		description: 'It says why'
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testCommitIsTriedAgain [
	"COORDINATOR_LOAD_IN_PROGRESS and STALE_MEMBER_EPOCH go away."

	| codes |
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer commitsAlone: false.
	self read: 1.
	codes := #( 14 113 16 ) asOrderedCollection.
	group refuseCommits: [ codes isEmpty ifFalse: [ codes removeFirst ] ].
	consumer commit.
	self assert: (group offsetAt: 'fruits' -> 0) equals: 1
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testCommitsFromTimeToTime [

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	consumer commitInterval: 10 milliSeconds.
	self read: 2.
	consumer nextWithin: 50 milliSeconds.
	self assert: [ (group offsetAt: 'fruits' -> 0) = 2 ] becomesTrueWithin: 2 seconds
]

{ #category : 'tests' }
KafkaGroupTest >> testCommittedPlaceIsDeleted [
	"The broker does not have the committed place any more, so the policy decides, and not the group again."

	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'apple' ) to: 'fruits' at: 0;
		deleteBefore: 1 in: 'fruits' at: 0.
	group offsetAt: 'fruits' -> 0 put: 0.
	self assert: (self read: 1) equals: #( 'apple' )
]

{ #category : 'tests - members' }
KafkaGroupTest >> testCoordinatorIsAwayForSomeTime [

	| codes |
	codes := #( 15 16 14 ) asOrderedCollection.
	group refuseHeartbeats: [ codes isEmpty ifFalse: [ codes removeFirst ] ].
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	self assert: (self read: 1) equals: #( 'pear' )
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testDeletedTopicIsNotCommitted [
	"The coordinator does not know the topic any more. The other one is committed, and nobody waits."

	self checkDeletedTopic: [ ]
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testDeletedTopicThatTheConsumerKnowsOf [
	"New metadata do not have the topic any more, so it has no id for the coordinator."

	self checkDeletedTopic: [ consumer cluster refreshMetadata ]
]

{ #category : 'tests' }
KafkaGroupTest >> testFirstReaderStartsAtTheBeginning [

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	self assert: (self read: 2) equals: #( 'pear' 'apple' ).
	consumer close.
	self assert: (group offsetAt: 'fruits' -> 0) equals: 2.
	self assertEmpty: group members
]

{ #category : 'tests - members' }
KafkaGroupTest >> testForbiddenGroup [

	group refuseHeartbeats: [ 30 ].
	self
		should: [ consumer nextWithin: 3 seconds ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'GROUP_AUTHORIZATION_FAILED'
		description: 'It says why'
]

{ #category : 'tests' }
KafkaGroupTest >> testGoesOnAtTheCommittedPlace [

	topics add: #( 'pear' 'apple' 'plum' ) to: 'fruits' at: 0.
	group offsetAt: 'fruits' -> 0 put: 2.
	self assert: (self read: 1) equals: #( 'plum' )
]

{ #category : 'tests' }
KafkaGroupTest >> testInternalTopicByName [
	"The user wants it."

	topics := KafkaFakeTopics on: broker topics: #( '__consumer_offsets' ) partitions: 1.
	group := KafkaFakeGroup on: broker topics: #( '__consumer_offsets' ).
	group assign: { ('__consumer_offsets' -> 0) }.
	topics add: #( 'place' ) to: '__consumer_offsets' at: 0.
	consumer := self prepare: (KafkaConsumer on: broker address group: 'readers' topics: #( '__consumer_offsets' )).
	self assert: (self read: 1) equals: #( 'place' )
]

{ #category : 'tests - lasting members' }
KafkaGroupTest >> testLastingMember [
	"It says that it comes back, and does what the others do in all else."

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	consumer groupInstanceId: 'shelf-1'.
	self read: 1.
	consumer close.
	self assert: (self heartbeats collect: [ :each | each instanceId ]) asSet asArray equals: #( 'shelf-1' ).
	self assert: self heartbeats last memberEpoch equals: -2.
	self assert: (broker requestsOf: KafkaOffsetCommitRequest) last groupInstanceId equals: 'shelf-1'.
	consumer := self newConsumer.
	consumer groupInstanceId: 'shelf-1'.
	self assert: (self read: 1) equals: #( 'apple' )
]

{ #category : 'tests - lasting members' }
KafkaGroupTest >> testLastingMemberLeavesForGood [

	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer groupInstanceId: 'shelf-1'.
	self read: 1.
	consumer closeForGood.
	self assert: self heartbeats last memberEpoch equals: -1.
	self assert: (group offsetAt: 'fruits' -> 0) equals: 1
]

{ #category : 'tests - lasting members' }
KafkaGroupTest >> testLastingMemberThatDied [
	"The coordinator keeps its name until it notices the silence. The next one waits for that."

	| codes |
	codes := #( 111 111 111 ) asOrderedCollection.
	group refuseHeartbeats: [ codes isEmpty ifFalse: [ codes removeFirst ] ].
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer groupInstanceId: 'shelf-1'.
	self assert: (self read: 1) equals: #( 'pear' ).
	self assertEmpty: codes
]

{ #category : 'tests - lasting members' }
KafkaGroupTest >> testNameOfALastingMemberIsTaken [
	"By one that lives, so waiting does not help."

	group refuseHeartbeats: [ 111 ].
	consumer groupInstanceId: 'shelf-1'.
	consumer settings retryTimeout: 100 milliSeconds.
	self
		should: [ consumer nextWithin: 3 seconds ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'UNRELEASED_INSTANCE_ID'
		description: 'It says why'
]

{ #category : 'tests - patterns' }
KafkaGroupTest >> testNamesAfterAPattern [
	"The coordinator keeps the pattern of a lasting member until it hears of another one. An empty one takes it away."

	consumer partitions.
	self assert: self heartbeats first subscribedTopicRegex equals: ''
]

{ #category : 'tests - members' }
KafkaGroupTest >> testPartitionGoesToAnotherMember [
	"It is committed before the coordinator hears that it is free."

	| revoked added |
	topics
		add: #( 'pear' 'apple' ) to: 'fruits' at: 0;
		add: #( 'walnut' ) to: 'nuts' at: 1.
	consumer
		whenAssigned: [ :partitions | added := partitions collect: [ :each | each key ] ];
		whenRevoked: [ :partitions | revoked := partitions collect: [ :each | each key ] ].
	self assert: (self read: 1) equals: #( 'pear' ).
	self assert: added equals: { ('fruits' -> 0) }.
	group assign: { ('nuts' -> 1) }.
	self
		assert: [
				consumer nextWithin: 0 seconds.
				revoked isNotNil ]
		becomesTrueWithin: 3 seconds.
	self assert: revoked equals: { ('fruits' -> 0) }.
	self assert: added equals: { ('nuts' -> 1) }.
	self assert: (group offsetAt: 'fruits' -> 0) > 0.
	self assert: (consumer partitions collect: [ :each | each key ]) equals: { ('nuts' -> 1) }
]

{ #category : 'tests - members' }
KafkaGroupTest >> testPartitionThatStays [
	"Its place does not move, and nothing is asked or read again."

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	self read: 1.
	group assign: {
			('fruits' -> 0).
			('nuts' -> 0) }.
	self assert: [ consumer partitions size = 2 ] becomesTrueWithin: 3 seconds.
	self assert: (self read: 1) equals: #( 'apple' )
]

{ #category : 'tests - patterns' }
KafkaGroupTest >> testPattern [
	"The coordinator compares it with the names. The consumer hears only of the topics that it gets."

	| first |
	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'walnut' ) to: 'nuts' at: 1.
	consumer := self newConsumerMatching: 'fru.*|nuts'.
	self assert: (self read: 1) equals: #( 'pear' ).
	first := self heartbeats first.
	self assert: first subscribedTopicRegex equals: 'fru.*|nuts'.
	self assertEmpty: first subscribedTopicNames.
	self assert: consumer cluster knownMetadata topics keys asArray equals: #( 'fruits' ).
	group assign: {
			('fruits' -> 0).
			('nuts' -> 1) }.
	self assert: (self read: 1) equals: #( 'walnut' )
]

{ #category : 'tests - patterns' }
KafkaGroupTest >> testPatternForgetsTopics [
	"Else the questions of a consumer would grow with each topic that has come and gone."

	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'walnut' ) to: 'nuts' at: 1.
	consumer := self newConsumerMatching: '.*'.
	self read: 1.
	group assign: { ('nuts' -> 1) }.
	self assert: (self read: 1) equals: #( 'walnut' ).
	self assert: (group offsetAt: 'fruits' -> 0) equals: 1.
	self
		assert: [
				consumer cluster refreshMetadata.
				consumer cluster knownMetadata topics keys asArray = #( 'nuts' ) ]
		becomesTrueWithin: 3 seconds
]

{ #category : 'tests - patterns' }
KafkaGroupTest >> testPatternLeavesOutInternalTopics [
	"Each commit writes a record there. A consumer that reads it would commit again, without end."

	topics := KafkaFakeTopics on: broker topics: #( 'fruits' '__consumer_offsets' ) partitions: 2.
	group := KafkaFakeGroup on: broker topics: #( 'fruits' '__consumer_offsets' ).
	group assign: {
			('__consumer_offsets' -> 0).
			('fruits' -> 0) }.
	topics
		add: #( 'place' ) to: '__consumer_offsets' at: 0;
		add: #( 'pear' ) to: 'fruits' at: 0.
	consumer := self newConsumerMatching: '.*'.
	self assert: (self read: 1) equals: #( 'pear' ).
	self assert: (consumer partitions collect: [ :each | each key ]) equals: { ('fruits' -> 0) }.
	self assert: (consumer nextWithin: 100 milliSeconds) isNil
]

{ #category : 'tests - patterns' }
KafkaGroupTest >> testPatternThatIsWrong [

	group refuseHeartbeats: [ 128 ].
	consumer := self newConsumerMatching: '(news'.
	self
		should: [ consumer nextWithin: 3 seconds ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'INVALID_REGULAR_EXPRESSION'
		description: 'It says why'
]

{ #category : 'tests - members' }
KafkaGroupTest >> testPutOutOfTheGroup [
	"The coordinator has forgotten the member. It joins again and goes on at the committed place, so one record is read twice."

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	consumer commitsAlone: false.
	self read: 1.
	consumer commit.
	self read: 1.
	group forget.
	self assert: (self read: 1) equals: #( 'apple' ).
	self assert: group members size equals: 1
]

{ #category : 'tests - commits' }
KafkaGroupTest >> testRecordOfAnErrorIsNotCommitted [

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	[ consumer do: [ :each | each offset = 1 ifTrue: [ 1 / 0 ] ] ]
		on: ZeroDivide
		do: [ :error | consumer close ].
	self assert: (group offsetAt: 'fruits' -> 0) equals: 1
]

{ #category : 'tests' }
KafkaGroupTest >> testTellsOnlyWhatHasChanged [

	| requests |
	consumer partitions.
	self assert: [ (broker requestsOf: KafkaConsumerGroupHeartbeatRequest) size > 4 ] becomesTrueWithin: 3 seconds.
	requests := broker requestsOf: KafkaConsumerGroupHeartbeatRequest.
	self assert: requests first memberEpoch equals: 0.
	self assert: requests first subscribedTopicNames asArray equals: #( 'fruits' 'nuts' ).
	self assert: requests first topicPartitions asArray equals: #(  ).
	requests allButFirst do: [ :each |
			self assert: each memberEpoch equals: 1.
			self assert: each subscribedTopicNames isNil ].
	self assert: (requests allButFirst reject: [ :each | each topicPartitions isNil ]) size equals: 1
]

{ #category : 'tests - members' }
KafkaGroupTest >> testTwoTopicsInOneGroup [

	topics
		add: #( 'pear' ) to: 'fruits' at: 1;
		add: #( 'walnut' ) to: 'nuts' at: 0.
	group assign: {
			('fruits' -> 1).
			('nuts' -> 0) }.
	self assertCollection: (self read: 2) hasSameElements: #( 'pear' 'walnut' )
]

{ #category : 'tests - members' }
KafkaGroupTest >> testUserIsAwayForTooLong [
	"The member leaves, and comes back with the next question."

	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	consumer
		commitsAlone: false;
		pollInterval: 100 milliSeconds.
	self read: 1.
	self assert: [ group members isEmpty ] becomesTrueWithin: 3 seconds.
	self assert: (self read: 1) equals: #( 'pear' ).
	self assert: group members size equals: 1
]
