Class {
	#name : 'KafkaClusterTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'cluster'
	],
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'running' }
KafkaClusterTest >> setUp [

	super setUp.
	broker leadTopics: #( 'a' 'b' ) partitions: 3.
	cluster := KafkaCluster on: broker address.
	cluster settings
		firstRetryDelay: 10 milliSeconds;
		retryTimeout: 2 seconds
]

{ #category : 'running' }
KafkaClusterTest >> tearDown [

	cluster close.
	super tearDown
]

{ #category : 'tests - metadata' }
KafkaClusterTest >> testAsksAgainWhenItIsOld [

	cluster settings metadataAge: 1 milliSecond.
	cluster topicNamed: 'a'.
	5 milliSeconds wait.
	cluster topicNamed: 'a'.
	self assert: (broker requestsOf: KafkaMetadataRequest) size equals: 2
]

{ #category : 'tests - metadata' }
KafkaClusterTest >> testAsksOnce [

	cluster topicNamed: 'a'.
	cluster topicNamed: 'a'.
	cluster leaderOf: 1 in: 'a'.
	self assert: (broker requestsOf: KafkaMetadataRequest) size equals: 1.
	cluster forgetMetadata.
	cluster topicNamed: 'a'.
	self assert: (broker requestsOf: KafkaMetadataRequest) size equals: 2
]

{ #category : 'tests - connections' }
KafkaClusterTest >> testClose [

	cluster topicNamed: 'a'.
	cluster close.
	self assert: [ broker numberOfConnections = 0 ] becomesTrueWithin: 5 seconds.
	cluster forgetMetadata.
	self should: [ cluster topicNamed: 'a' ] raise: KafkaClosed
]

{ #category : 'tests' }
KafkaClusterTest >> testCoordinator [

	| found |
	broker beCoordinator.
	found := cluster coordinatorOf: 'readers' type: 0.
	self assert: found id equals: 1.
	cluster coordinatorOf: 'readers' type: 0.
	self assert: (broker requestsOf: KafkaFindCoordinatorRequest) size equals: 1.
	cluster forgetCoordinatorOf: 'readers' type: 0.
	cluster coordinatorOf: 'readers' type: 0.
	self assert: (broker requestsOf: KafkaFindCoordinatorRequest) size equals: 2
]

{ #category : 'tests' }
KafkaClusterTest >> testCoordinatorThatMoved [
	"The error is told, and the next attempt looks for the new coordinator."

	| count answer |
	count := 0.
	broker beCoordinator.
	broker
		on: KafkaConsumerGroupHeartbeatRequest
		do: [
				count := count + 1.
				KafkaConsumerGroupHeartbeatResponse new
					errorCode: (count = 1
							 ifTrue: [ 16 ]
							 ifFalse: [ 0 ]);
					yourself ].
	answer := cluster retry: [
			          cluster
				          askCoordinatorOf: 'readers'
				          type: 0
				          request: KafkaConsumerGroupHeartbeatRequest new
				          errorCode: [ :each | each errorCode ] ].
	self assert: answer errorCode equals: 0.
	self assert: count equals: 2.
	self assert: (broker requestsOf: KafkaFindCoordinatorRequest) size equals: 2
]

{ #category : 'tests - connections' }
KafkaClusterTest >> testNewConnectionAfterTheBrokerWentAway [

	| first |
	first := cluster connectionTo: (cluster leaderOf: 0 in: 'a') role: #shared.
	broker dropConnections.
	self assert: [ first isUsable not ] becomesTrueWithin: 5 seconds.
	cluster forgetMetadata.
	self assert: (cluster topicNamed: 'a') name equals: 'a'
]

{ #category : 'tests' }
KafkaClusterTest >> testNewPartitionsDoNotGoAway [
	"A broker that is behind does not know them yet. When it does, all are there. A topic that was deleted and made again is another one."

	| known behind |
	known := KafkaMetadata from: (broker metadataOf: #( 'a' ) partitions: 3) after: KafkaMetadata new.
	behind := KafkaMetadata from: (broker metadataOf: #( 'a' ) partitions: 1) after: known.
	self assert: ((behind topicNamed: 'a') partitions collect: [ :each | each index ] as: Array) equals: #( 0 1 2 ).
	known := KafkaMetadata from: (broker metadataOf: #( 'a' ) partitions: 5) after: behind.
	self assert: ((known topicNamed: 'a') partitions collect: [ :each | each index ] as: Array) equals: #( 0 1 2 3 4 ).
	behind := broker metadataOf: #( 'a' ) partitions: 1.
	behind topics first topicId: UUID new.
	self assert: ((KafkaMetadata from: behind after: known) topicNamed: 'a') partitions size equals: 1
]

{ #category : 'tests - retrying' }
KafkaClusterTest >> testNoRetryWhenItCannotHelp [

	| count |
	count := 0.
	self
		should: [
				cluster retry: [
						count := count + 1.
						KafkaServerError signalCode: 10 ] ]
		raise: KafkaServerError.
	self assert: count equals: 1
]

{ #category : 'tests - metadata' }
KafkaClusterTest >> testOldLeaderDoesNotComeBack [
	"A broker that is behind can still name the leader of before."

	| epoch |
	epoch := 5.
	broker
		on: KafkaMetadataRequest
		do: [
				| answer |
				answer := broker metadataOf: #( 'a' ) partitions: 1.
				answer topics first partitions first leaderEpoch: epoch.
				answer ].
	cluster topicNamed: 'a'.
	epoch := 4.
	cluster forgetMetadata.
	self assert: ((cluster topicNamed: 'a') partitionAt: 0) leaderEpoch equals: 5
]

{ #category : 'tests - connections' }
KafkaClusterTest >> testOneConnectionForEachRole [

	| leader first |
	leader := cluster leaderOf: 0 in: 'a'.
	first := cluster connectionTo: leader role: #shared.
	self assert: (cluster connectionTo: leader role: #shared) identicalTo: first.
	self deny: (cluster connectionTo: leader role: #fetch) identicalTo: first
]

{ #category : 'tests - metadata' }
KafkaClusterTest >> testPartitionWithoutLeader [

	broker
		on: KafkaMetadataRequest
		do: [
				| answer |
				answer := broker metadataOf: #( 'a' ) partitions: 1.
				answer topics first partitions first leaderId: -1.
				answer ].
	self
		should: [ cluster leaderOf: 0 in: 'a' ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'LEADER_NOT_AVAILABLE'
		description: 'It can be tried again'
]

{ #category : 'tests - retrying' }
KafkaClusterTest >> testRetry [

	| count |
	count := 0.
	self
		assert: (cluster retry: [
					 count := count + 1.
					 count < 3 ifTrue: [ KafkaServerError signalCode: 7 ].
					 count ])
		equals: 3
]

{ #category : 'tests - retrying' }
KafkaClusterTest >> testRetryEnds [

	self should: [ cluster retry: [ KafkaServerError signalCode: 7 ] within: 50 milliSeconds ] raise: KafkaServerError
]

{ #category : 'tests - connections' }
KafkaClusterTest >> testSecondAddressWhenTheFirstIsSilent [

	| other address |
	other := KafkaFakeBroker new.
	other start.
	address := other address.
	other stop.
	cluster settings brokers: ('{1},{2}' format: {
				 address.
				 broker address }).
	self assert: (cluster topicNamed: 'b') name equals: 'b'
]

{ #category : 'tests - metadata' }
KafkaClusterTest >> testTopic [

	| topic |
	topic := cluster topicNamed: 'a'.
	self assert: topic name equals: 'a'.
	self assert: topic partitions size equals: 3.
	self assert: (cluster leaderOf: 2 in: 'a') id equals: 1.
	self assert: (cluster metadata nameOfTopic: (broker idOf: 'a') ifAbsent: [ nil ]) equals: 'a'
]

{ #category : 'tests - metadata' }
KafkaClusterTest >> testTopicThatComesLater [

	| count |
	count := 0.
	broker
		on: KafkaMetadataRequest
		do: [
				count := count + 1.
				broker
					metadataOf: (count < 3
							 ifTrue: [ #(  ) ]
							 ifFalse: [ #( 'c' ) ])
					partitions: 1 ].
	self assert: (cluster topicNamed: 'c') name equals: 'c'.
	self assert: count equals: 3
]

{ #category : 'tests - metadata' }
KafkaClusterTest >> testUnknownTopic [

	cluster settings retryTimeout: 100 milliSeconds.
	self
		should: [ cluster topicNamed: 'c' ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'UNKNOWN_TOPIC_OR_PARTITION'
		description: 'After some attempts'.
	self assert: (broker requestsOf: KafkaMetadataRequest) size > 1
]
