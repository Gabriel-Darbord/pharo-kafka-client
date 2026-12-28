"
I am the coordinator of one group for a KafkaFakeBroker. The test says which partitions the members get.

```
group := KafkaFakeGroup on: broker topics: #( 'fruits' ).
group assign: { ('fruits' -> 0) }.
```

- assigned: the partitions, for each member that asks;
- epochs: from the id of a member to its epoch;
- told: the ids of the members that know the partitions of now;
- offsets: what was committed, from a partition to an offset;
- leaderEpochs: from a partition to the epoch of the leader that wrote the record before that offset;
- commits: each commit, as an array of the partition, the offset and the epoch of the member;
- deleted: the names of the topics that are gone, for which I take no commit;
- heartbeatRefusal, commitRefusal: blocks that get the request, and answer the code of an error, or nil.
"
Class {
	#name : 'KafkaFakeGroup',
	#superclass : 'Object',
	#instVars : [
		'broker',
		'guard',
		'names',
		'assigned',
		'epochs',
		'told',
		'offsets',
		'commits',
		'heartbeatRefusal',
		'commitRefusal',
		'leaderEpochs',
		'deleted'
	],
	#category : 'Kafka-Tests-Consumer',
	#package : 'Kafka-Tests',
	#tag : 'Consumer'
}

{ #category : 'instance creation' }
KafkaFakeGroup class >> on: aKafkaFakeBroker topics: topicNames [

	^ self new
		  setBroker: aKafkaFakeBroker topics: topicNames;
		  yourself
]

{ #category : 'settings' }
KafkaFakeGroup >> assign: places [
	"The members hear of it with their next heartbeat."

	guard critical: [
			assigned := places.
			told := Set new ]
]

{ #category : 'answering' }
KafkaFakeGroup >> assignment [

	^ KafkaConsumerGroupHeartbeatResponseAssignment new
		  topicPartitions: ((assigned groupedBy: [ :each | each key ]) associations collect: [ :topic |
						   KafkaConsumerGroupHeartbeatResponseTopicPartitions new
							   topicId: (broker idOf: topic key);
							   partitions: (topic value collect: [ :each | each value ]);
							   yourself ]);
		  yourself
]

{ #category : 'answering' }
KafkaFakeGroup >> codeFor: aRequest [
	"25 says that I do not know the member, and 113 that it has another epoch."

	| epoch |
	epoch := epochs at: aRequest memberId ifAbsent: [ ^ 25 ].
	^ epoch = aRequest generationIdOrMemberEpoch
		  ifTrue: [ 0 ]
		  ifFalse: [ 113 ]
]

{ #category : 'answering' }
KafkaFakeGroup >> commit: aRequest [
	"All or nothing, except for a topic that is gone. A real coordinator decides for each partition."

	| code |
	code := (commitRefusal cull: aRequest) ifNil: [ self codeFor: aRequest ].
	^ KafkaOffsetCommitResponse new
		  topics: (aRequest topics collect: [ :topic | self commit: topic of: aRequest code: code ]);
		  yourself
]

{ #category : 'answering' }
KafkaFakeGroup >> commit: aTopic of: aRequest code: anInteger [
	"100 says that nobody knows the id of the topic."

	| name code |
	name := self nameOf: aTopic.
	code := (deleted includes: name)
		        ifTrue: [ 100 ]
		        ifFalse: [ anInteger ].
	^ KafkaOffsetCommitResponseTopic new
		  topicId: aTopic topicId;
		  partitions: (aTopic partitions collect: [ :each |
						   code = 0 ifTrue: [ self keep: each of: name epoch: aRequest generationIdOrMemberEpoch ].
						   KafkaOffsetCommitResponsePartition new
							   partitionIndex: each partitionIndex;
							   errorCode: code;
							   yourself ]);
		  yourself
]

{ #category : 'accessing' }
KafkaFakeGroup >> commits [

	^ guard critical: [ commits asArray ]
]

{ #category : 'settings' }
KafkaFakeGroup >> delete: aTopicName [
	"The members lose its partitions."

	guard critical: [ deleted add: aTopicName ].
	self assign: (assigned reject: [ :each | each key = aTopicName ])
]

{ #category : 'answering' }
KafkaFakeGroup >> fetch: aRequest [

	| group |
	group := aRequest groups first.
	^ KafkaOffsetFetchResponse new
		  groups: { (KafkaOffsetFetchResponseGroup new
				   groupId: group groupId;
				   topics: (group topics collect: [ :topic |
								    KafkaOffsetFetchResponseTopics new
									    topicId: topic topicId;
									    partitions: (topic partitionIndexes collect: [ :index |
													     | place |
													     place := (self nameOf: topic) -> index.
													     KafkaOffsetFetchResponsePartitions new
														     partitionIndex: index;
														     committedOffset: (offsets at: place ifAbsent: [ -1 ]);
														     committedLeaderEpoch: (leaderEpochs at: place ifAbsent: [ -1 ]);
														     yourself ]);
									    yourself ]);
				   yourself) };
		  yourself
]

{ #category : 'settings' }
KafkaFakeGroup >> forget [
	"As when a member was silent for too long."

	guard critical: [ epochs := Dictionary new ]
]

{ #category : 'answering' }
KafkaFakeGroup >> heartbeat: aRequest [

	| response code id |
	id := aRequest memberId.
	response := KafkaConsumerGroupHeartbeatResponse new.
	response
		memberId: id;
		heartbeatIntervalMs: 20.
	aRequest memberEpoch < 0 ifTrue: [
			epochs removeKey: id ifAbsent: [ ].
			^ response
				  memberEpoch: aRequest memberEpoch;
				  yourself ].
	code := (heartbeatRefusal cull: aRequest) ifNil: [
			        (aRequest memberEpoch > 0 and: [ (epochs includesKey: id) not ])
				        ifTrue: [ 25 ]
				        ifFalse: [ 0 ] ].
	code = 0 ifFalse: [
			^ response
				  errorCode: code;
				  yourself ].
	(aRequest memberEpoch = 0 or: [ (told includes: id) not ]) ifTrue: [
			epochs at: id put: (epochs at: id ifAbsent: [ 0 ]) + 1.
			told add: id.
			response assignment: self assignment ].
	^ response
		  memberEpoch: (epochs at: id);
		  yourself
]

{ #category : 'initialization' }
KafkaFakeGroup >> initialize [

	super initialize.
	guard := Semaphore forMutualExclusion.
	assigned := #(  ).
	deleted := Set new.
	epochs := Dictionary new.
	told := Set new.
	offsets := Dictionary new.
	leaderEpochs := Dictionary new.
	commits := OrderedCollection new.
	heartbeatRefusal := [ nil ].
	commitRefusal := [ nil ]
]

{ #category : 'answering' }
KafkaFakeGroup >> keep: aCommitPartition of: aString epoch: epoch [

	| place |
	place := aString -> aCommitPartition partitionIndex.
	offsets at: place put: aCommitPartition committedOffset.
	leaderEpochs at: place put: aCommitPartition committedLeaderEpoch.
	commits add: {
			place.
			aCommitPartition committedOffset.
			epoch }
]

{ #category : 'accessing' }
KafkaFakeGroup >> members [

	^ guard critical: [ epochs keys asArray ]
]

{ #category : 'private' }
KafkaFakeGroup >> nameOf: aTopic [

	^ names detect: [ :each | (broker idOf: each) = aTopic topicId ]
]

{ #category : 'accessing' }
KafkaFakeGroup >> offsetAt: aPlace [
	"nil when nothing was committed."

	^ guard critical: [ offsets at: aPlace ifAbsent: [ nil ] ]
]

{ #category : 'accessing' }
KafkaFakeGroup >> offsetAt: aPlace put: anInteger [

	guard critical: [ offsets at: aPlace put: anInteger ]
]

{ #category : 'settings' }
KafkaFakeGroup >> refuseCommits: aBlock [

	commitRefusal := aBlock
]

{ #category : 'settings' }
KafkaFakeGroup >> refuseHeartbeats: aBlock [

	heartbeatRefusal := aBlock
]

{ #category : 'initialization' }
KafkaFakeGroup >> setBroker: aKafkaFakeBroker topics: topicNames [

	broker := aKafkaFakeBroker.
	names := topicNames.
	broker
		beCoordinator;
		on: KafkaConsumerGroupHeartbeatRequest
		do: [ :request | guard critical: [ self heartbeat: request ] ];
		on: KafkaOffsetFetchRequest
		do: [ :request | guard critical: [ self fetch: request ] ];
		on: KafkaOffsetCommitRequest
		do: [ :request | guard critical: [ self commit: request ] ]
]
