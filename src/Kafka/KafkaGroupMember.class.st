"
I am one member of a consumer group. One broker, the coordinator of the group, gives each partition to one member. I speak the protocol of KIP-848, where the coordinator decides alone, and changes only the partitions that have to move.

A process of my own sends a sign of life every few seconds, also while the user works on a record for long. In it I say which partitions I have, and the answer says which ones I should have. When I have to give one back, the consumer first commits what was read of it, and then I tell the coordinator, which gives it to another member.

The coordinator can put me out of the group, after a long silence for example. Then another member may have my partitions already. The consumer drops them without a commit, and I join again.

When the user does not ask for records for longer than pollInterval, I leave the group, so that somebody else reads. I join again when the user is back.

With an instanceId I am a lasting member. When I leave, the coordinator keeps my partitions for me until its session timeout is over, and gives them to the next member with the same instanceId. After a crash it does not know yet that I am gone, and refuses that member. The member tries again for as long as retryTimeout: says.

- epoch: the number that the coordinator gives me. 0 says that I want to join, -1 that I leave, -2 that I leave and come back;
- instanceId: what a lasting member is called, or nil;
- leavesForGood: whether also a lasting member gives up its partitions when it leaves;
- takenTime: since when another member has my instanceId, or nil;
- pattern: a regular expression that the coordinator compares with the names of all topics, or nil when the user gave the names;
- incarnation: how many times I have lost all my partitions;
- owned: the partitions that the consumer reads now;
- assigned: what the coordinator said last, with the ids of the topics;
- tellsAll: whether the next sign of life says everything again, after a failure for example;
- tellsOwned: whether owned has changed since the last one;
- isAway: whether I left because the user was away;
- committed: the offsets that the coordinator has from me;
- toCommit: offsets that my process commits at the next occasion.
"
Class {
	#name : 'KafkaGroupMember',
	#superclass : 'KafkaAssignment',
	#instVars : [
		'groupId',
		'memberId',
		'epoch',
		'incarnation',
		'owned',
		'assigned',
		'tellsAll',
		'tellsOwned',
		'interval',
		'failures',
		'failure',
		'pollInterval',
		'pollTime',
		'isAway',
		'isStopping',
		'guard',
		'wakeup',
		'ended',
		'committed',
		'toCommit',
		'instanceId',
		'pattern',
		'takenTime',
		'leavesForGood'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'running' }
KafkaGroupMember >> abandon [
	"Without an epoch I have nothing to leave."

	isStopping := true.
	epoch := 0.
	wakeup signal
]

{ #category : 'private' }
KafkaGroupMember >> ask: aRequest [

	^ cluster
		  askCoordinatorOf: groupId
		  type: 0
		  request: aRequest
		  errorCode: [ :answer | answer errorCode ]
]

{ #category : 'heartbeat' }
KafkaGroupMember >> beat [
	"One sign of life."

	| request |
	request := guard critical: [ self nextRequest ].
	[ self take: (self ask: request) ]
		on: KafkaError
		do: [ :error | self takeFailure: error ]
]

{ #category : 'offsets' }
KafkaGroupMember >> commit: someKafkaConsumedOffsets [

	self retryCommit: [ self commitOnce: someKafkaConsumedOffsets errorCode: [ :answer | KafkaConsumedOffsets firstErrorIn: answer ] ]
]

{ #category : 'committing' }
KafkaGroupMember >> commit: someKafkaConsumedOffsets through: aKafkaSender [

	| start |
	start := incarnation.
	aKafkaSender
		commitOffsets: [
				start = incarnation ifFalse: [ KafkaServerError signalCode: 25 ].
				(self
					 fill: KafkaTxnOffsetCommitRequest new
					 with: someKafkaConsumedOffsets
					 topicsAs: KafkaTxnOffsetCommitRequestTopic
					 partitionsAs: KafkaTxnOffsetCommitRequestPartition)
					generationIdOrMemberEpoch: epoch;
					yourself ]
		of: groupId
]

{ #category : 'offsets' }
KafkaGroupMember >> commitLast: someKafkaConsumedOffsets [
	"UNKNOWN_TOPIC_OR_PARTITION and UNKNOWN_TOPIC_ID can go away when a topic is new. Here the topic was read, so it is gone, and its place with it. The Java client does not wait for it either. The coordinator takes the places of the other topics in the same request."

	self retryCommit: [
			| offsets |
			offsets := someKafkaConsumedOffsets onlyTopicsIn: cluster knownMetadata.
			offsets isEmpty ifFalse: [
				self commitOnce: offsets errorCode: [ :answer | KafkaConsumedOffsets firstErrorIn: answer except: #( 3 100 ) ] ] ]
]

{ #category : 'private' }
KafkaGroupMember >> commitOnce: someKafkaConsumedOffsets errorCode: aBlock [

	| request |
	request := self
		           fill: KafkaOffsetCommitRequest new
		           with: someKafkaConsumedOffsets
		           topicsAs: KafkaOffsetCommitRequestTopic
		           partitionsAs: KafkaOffsetCommitRequestPartition.
	request generationIdOrMemberEpoch: epoch.
	cluster
		askCoordinatorOf: groupId
		type: 0
		request: request
		errorCode: aBlock.
	guard critical: [ committed addAll: someKafkaConsumedOffsets ]
]

{ #category : 'offsets' }
KafkaGroupMember >> commitSoon: someKafkaConsumedOffsets [

	guard critical: [ toCommit := someKafkaConsumedOffsets ].
	wakeup signal
]

{ #category : 'private' }
KafkaGroupMember >> commitWaiting [
	"When it fails, the next occasion commits the same and more."

	| offsets |
	offsets := guard critical: [
			           | all |
			           all := toCommit.
			           toCommit := KafkaConsumedOffsets new.
			           all ].
	(offsets isEmpty or: [ epoch < 1 ]) ifTrue: [ ^ self ].
	[ self commitOnce: offsets errorCode: [ :answer | KafkaConsumedOffsets firstErrorIn: answer ] ]
		on: KafkaError
		do: [ :error | error isMemberLost ifTrue: [ self takeFailure: error ] ]
]

{ #category : 'offsets' }
KafkaGroupMember >> committedOffsetsOf: somePartitions [
	"Tries once. An offset of a transaction that is still open is an error that can be tried again."

	| offsets group |
	offsets := KafkaConsumedOffsets new.
	group := (cluster
		          askCoordinatorOf: groupId
		          type: 0
		          request: (self offsetRequestFor: somePartitions)
		          errorCode: [ :answer | answer groups first errorCode ]) groups first.
	group topics do: [ :topic |
			| name |
			name := topic name ifEmpty: [ cluster knownMetadata nameOfTopic: topic topicId ifAbsent: [ nil ] ].
			topic partitions do: [ :each |
					KafkaServerError signalCode: each errorCode.
					each committedOffset < 0 ifFalse: [
						offsets at: name -> each partitionIndex put: each committedOffset leaderEpoch: each committedLeaderEpoch ] ] ].
	guard critical: [ committed addAll: offsets ].
	^ offsets
]

{ #category : 'accessing' }
KafkaGroupMember >> epoch [

	^ epoch
]

{ #category : 'private' }
KafkaGroupMember >> failWith: aKafkaError [

	failure := aKafkaError.
	news signal
]

{ #category : 'committing' }
KafkaGroupMember >> fill: aKafkaRequest with: someKafkaConsumedOffsets topicsAs: aTopicClass partitionsAs: aPartitionClass [

	^ aKafkaRequest
		  groupId: groupId;
		  memberId: memberId;
		  groupInstanceId: instanceId;
		  topics: (someKafkaConsumedOffsets topicsAs: aTopicClass partitionsAs: aPartitionClass in: cluster knownMetadata);
		  yourself
]

{ #category : 'private' }
KafkaGroupMember >> goAway [

	isAway := true.
	self leave.
	self loseAll
]

{ #category : 'accessing' }
KafkaGroupMember >> groupId [

	^ groupId
]

{ #category : 'accessing' }
KafkaGroupMember >> groupId: aString [

	groupId := aString
]

{ #category : 'offsets' }
KafkaGroupMember >> hasCommitted: offset at: aPartition [

	^ guard critical: [ (committed offsetAt: aPartition) = offset ]
]

{ #category : 'accessing' }
KafkaGroupMember >> incarnation [

	^ incarnation
]

{ #category : 'initialization' }
KafkaGroupMember >> initialize [

	super initialize.
	memberId := UUID new asString.
	epoch := 0.
	incarnation := 0.
	owned := #(  ).
	tellsAll := true.
	tellsOwned := false.
	leavesForGood := false.
	interval := 1000.
	failures := 0.
	isAway := false.
	isStopping := false.
	guard := Semaphore forMutualExclusion.
	wakeup := Semaphore new.
	ended := Semaphore new.
	committed := KafkaConsumedOffsets new.
	toCommit := KafkaConsumedOffsets new
]

{ #category : 'accessing' }
KafkaGroupMember >> instanceId: aString [

	instanceId := aString
]

{ #category : 'private' }
KafkaGroupMember >> isKnown: aTopicId in: aKafkaMetadata [

	^ (aKafkaMetadata nameOfTopic: aTopicId ifAbsent: [ nil ]) isNotNil
]

{ #category : 'private' }
KafkaGroupMember >> isUserAway [

	^ isAway not and: [ Time millisecondClockValue - pollTime > pollInterval asMilliSeconds ]
]

{ #category : 'testing' }
KafkaGroupMember >> keepsOffsets [

	^ true
]

{ #category : 'private' }
KafkaGroupMember >> leave [

	epoch > 0 ifFalse: [ ^ self ].
	[
		self ask: (self newRequest
				 memberEpoch: self leavingEpoch;
				 yourself) ]
		on: KafkaError
		do: [ "The coordinator notices my silence" ].
	epoch := 0
]

{ #category : 'accessing' }
KafkaGroupMember >> leavesForGood: aBoolean [

	leavesForGood := aBoolean
]

{ #category : 'private' }
KafkaGroupMember >> leavingEpoch [

	^ (instanceId isNil or: [ leavesForGood ])
		  ifTrue: [ -1 ]
		  ifFalse: [ -2 ]
]

{ #category : 'running' }
KafkaGroupMember >> live [

	self isUserAway ifTrue: [ self goAway ].
	isAway ifTrue: [ ^ self sleepFor: 1000 ].
	self beat.
	self commitWaiting.
	self sleepFor: (failures = 0
			 ifTrue: [ interval ]
			 ifFalse: [ cluster settings retryDelayAfter: failures ])
]

{ #category : 'private' }
KafkaGroupMember >> loseAll [
	"I am not in the group any more, and join again at once. The consumer sees it by the incarnation."

	guard critical: [
			epoch := 0.
			incarnation := incarnation + 1.
			assigned := nil.
			owned := #(  ).
			partitions := #(  ).
			tellsAll := true.
			committed := KafkaConsumedOffsets new.
			toCommit := KafkaConsumedOffsets new ].
	wakeup signal.
	news signal
]

{ #category : 'accessing' }
KafkaGroupMember >> memberId [

	^ memberId
]

{ #category : 'private' }
KafkaGroupMember >> metadataWithAssigned [
	"With a pattern I hear of a topic only by its id."

	| metadata unknown |
	metadata := cluster knownMetadata.
	unknown := assigned reject: [ :each | self isKnown: each topicId in: metadata ].
	unknown ifEmpty: [ ^ metadata ].
	pattern ifNil: [ cluster refreshMetadata ] ifNotNil: [ cluster addTopicsWithIds: (unknown collect: [ :each | each topicId ]) ].
	^ cluster knownMetadata
]

{ #category : 'private' }
KafkaGroupMember >> newRequest [

	| request |
	request := KafkaConsumerGroupHeartbeatRequest new.
	^ request
		  groupId: groupId;
		  memberId: memberId;
		  memberEpoch: epoch;
		  instanceId: instanceId;
		  yourself
]

{ #category : 'private' }
KafkaGroupMember >> nextRequest [
	"Only what has changed, except after a failure. A lasting member can have been here with a pattern before, and the coordinator keeps that until it hears of another one."

	| request |
	request := self newRequest.
	tellsAll ifTrue: [
			request
				rebalanceTimeoutMs: pollInterval asMilliSeconds;
				subscribedTopicNames: topicNames;
				subscribedTopicRegex: (pattern ifNil: [ '' ]) ].
	(tellsAll or: [ tellsOwned ]) ifTrue: [ request topicPartitions: self ownedById ].
	(tellsOwned and: [ pattern isNotNil ]) ifTrue: [ cluster keepTopicsNamed: (owned , partitions collect: [ :each | each key ]) ].
	tellsAll := false.
	tellsOwned := false.
	^ request
]

{ #category : 'running' }
KafkaGroupMember >> notePoll [

	pollTime := Time millisecondClockValue.
	isAway ifTrue: [
			isAway := false.
			wakeup signal ].
	failure ifNotNil: [ failure copy signal ]
]

{ #category : 'private' }
KafkaGroupMember >> offsetRequestFor: somePartitions [

	| group metadata |
	metadata := cluster knownMetadata.
	group := KafkaOffsetFetchRequestGroup new.
	group
		groupId: groupId;
		memberId: memberId;
		memberEpoch: epoch;
		topics: ((somePartitions groupedBy: [ :each | each key ]) associations collect: [ :topic |
						 KafkaOffsetFetchRequestTopics new
							 name: topic key;
							 topicId: (metadata topicNamed: topic key) id;
							 partitionIndexes: (topic value collect: [ :each | each value ]);
							 yourself ]).
	^ KafkaOffsetFetchRequest new
		  groups: { group };
		  requireStable: true;
		  yourself
]

{ #category : 'private' }
KafkaGroupMember >> ownedById [
	"A topic that was deleted has no name here any more."

	| topics |
	topics := cluster knownMetadata topics.
	^ ((owned select: [ :each | topics includesKey: each key ]) groupedBy: [ :each | each key ]) associations collect: [ :each |
			  KafkaConsumerGroupHeartbeatRequestTopicPartitions new
				  topicId: (topics at: each key) id;
				  partitions: (each value collect: [ :partition | partition value ]);
				  yourself ]
]

{ #category : 'running' }
KafkaGroupMember >> owns: somePartitions incarnation: anInteger [

	guard critical: [
			(anInteger = incarnation and: [ somePartitions ~= owned ]) ifTrue: [
					owned := somePartitions.
					tellsOwned := true ] ].
	wakeup signal
]

{ #category : 'private' }
KafkaGroupMember >> partitionsOf: anAssignedTopic in: aKafkaMetadata [
	"A pattern does not mean the topics in which Apache Kafka keeps its own data. Each commit writes a record to one of them, so a consumer that reads it would commit again, without end. The coordinator does not leave them out."

	| topic |
	topic := aKafkaMetadata topicNamed: (aKafkaMetadata nameOfTopic: anAssignedTopic topicId ifAbsent: [ nil ]).
	(pattern isNotNil and: [ topic isInternal ]) ifTrue: [ ^ #(  ) ].
	^ anAssignedTopic partitions collect: [ :index | topic name -> index ]
]

{ #category : 'accessing' }
KafkaGroupMember >> pattern: aString [

	pattern := aString
]

{ #category : 'accessing' }
KafkaGroupMember >> pollInterval: aDuration [

	pollInterval := aDuration
]

{ #category : 'private' }
KafkaGroupMember >> retryCommit: aBlock [
	"When the coordinator has just given me another epoch, I wait for it."

	| start |
	guard critical: [ toCommit := KafkaConsumedOffsets new ].
	start := incarnation.
	cluster retry: [
			start = incarnation ifFalse: [ KafkaServerError signalCode: 25 ].
			aBlock
				on: KafkaServerError
				do: [ :error |
						error isMemberEpochStale ifTrue: [ wakeup signal ].
						error pass ] ]
]

{ #category : 'running' }
KafkaGroupMember >> run [
	"Whatever goes wrong, the user is told."

	[ [ isStopping or: [ failure isNotNil ] ] whileFalse: [ self live ] ]
		on: Error
		do: [ :error | self failWith: (KafkaError new messageText: 'The member of the group has failed: ' , error description) ].
	ended signal
]

{ #category : 'private' }
KafkaGroupMember >> sleepFor: milliseconds [

	wakeup waitTimeoutMilliseconds: milliseconds.
	wakeup consumeAllSignals
]

{ #category : 'running' }
KafkaGroupMember >> start [

	topicNames do: [ :each | cluster addTopicNamed: each ].
	pollTime := Time millisecondClockValue.
	[ self run ] forkAt: KafkaConnection priority named: 'Kafka member of ' , groupId
]

{ #category : 'running' }
KafkaGroupMember >> stop [
	"Leaves the group, so that the others get my partitions at once. When that fails they get them after a while."

	isStopping := true.
	wakeup signal.
	ended waitTimeoutMilliseconds: cluster settings requestTimeout asMilliSeconds.
	self leave
]

{ #category : 'heartbeat' }
KafkaGroupMember >> take: aResponse [

	failures := 0.
	takenTime := nil.
	epoch := aResponse memberEpoch.
	interval := aResponse heartbeatIntervalMs.
	aResponse assignment ifNotNil: [ :new | assigned := new topicPartitions ].
	self takeAssigned
]

{ #category : 'private' }
KafkaGroupMember >> takeAssigned [
	"The coordinator can know a topic before I do. Then I ask for its name now, and take it the next time when that did not help."

	| metadata known new |
	assigned ifNil: [ ^ self ].
	metadata := self metadataWithAssigned.
	known := assigned select: [ :each | self isKnown: each topicId in: metadata ].
	new := known flatCollect: [ :each | self partitionsOf: each in: metadata ] as: Array.
	known size = assigned size ifTrue: [ assigned := nil ].
	(new size = partitions size and: [ new includesAll: partitions ]) ifTrue: [ ^ self ].
	partitions := new.
	news signal
]

{ #category : 'heartbeat' }
KafkaGroupMember >> takeFailure: aKafkaError [
	"After an answer that got lost nobody knows what the coordinator has heard, so I say everything again."

	tellsAll := true.
	aKafkaError isMemberLost ifTrue: [ ^ self loseAll ].
	(aKafkaError isRetriable or: [ aKafkaError isInstanceIdTaken and: [ self waitsForInstanceId ] ]) ifFalse: [
		^ self failWith: aKafkaError ].
	failures := failures + 1
]

{ #category : 'private' }
KafkaGroupMember >> waitsForInstanceId [
	"The member that had it can have died. The coordinator notices that by its silence."

	takenTime ifNil: [ takenTime := Time millisecondClockValue ].
	^ (Time millisecondsSince: takenTime) < cluster settings retryTimeout asMilliSeconds
]
